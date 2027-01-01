# Data-Plane Concurrency

Committed node capabilities are control-plane configuration. A retained outbound peer pool owns
their coherent receive-bound publication; changing it replaces neither slots nor stream-release
waiters. Relay sends read that retained publication after their existing target selection.
`RelaySliceCursor` in `nervix-relay-slicing` owns contiguous unadmitted ranges and decides which
part of a batch goes next: it judges a part against the bounds its receiver named, and halves one
with more rows than either node describes at once. Only confirmed admission advances its prefix, and
the remote ACK owner admits the same registration range. Refusal and cancellation never reassign an
admitted prefix. The cursor is a synchronous decision over full-width row counts and sizes, and the
Kani proofs `relay-part-fit`, `relay-part-cut`, `relay-part-admission` and `relay-part-bounds` prove
it. The same cursor halves the rows a sending node has no room for at once. `RecordSizes` in that
crate decides how many rows' records fit a room of a node's relay memory, which the proof
`relay-part-records` covers for every room and every size. The publication/cursor Shuttle check
explores a lowering publication racing stale sizing and admission; it observes owner operations, not
ArcSwap internals or networks. The real-transport tests and public native-client rolling scenarios
cover the wire and row shares.

*Plexus, the Nervix graph definition language.*

Nervix keeps the paths that carry records, batches, remote relay frames, and acknowledgements free
from shared coordination that is unrelated to the record being processed. This is the
contentionless data-plane rule. It applies after a runtime task has started and its graph, routing,
state, metric, and connector handles have been resolved.

[Execution Plans](./execution-plans.md) describes the revision that installs and publishes those
handles before record and batch work begins.

[SIMD Kernels](./simd-kernels.md) defines the pure buffer boundary that folds batch latency and
computes admission, arithmetic, and byte masks. Its cached CPU level is process-wide detection
under an unmodeled permission; it carries no protocol state. Batch-local reductions preserve this
chapter's ownership and bounded synchronization rules, including one accumulator lock and one
wall-clock read per delivery-latency series per batch.

The hot paths are:

- accepting one record from an ingestor
- admitting and fanning out one relay batch
- executing one processor batch for a branch
- receiving and admitting one remote relay frame
- creating, sharing, and resolving one acknowledgement

One Core NATS emitter owns its pending-write state, including a nonzero record count and the
connection expected to flush it. The driver exposes its successful-connection generation as a
value, which the emitter captures before hand-over and checks after the driver's flush completes.
There is no shared connector map, lock or callback publication in this check. The driver's
private socket and atomics remain outside Nervix's modeled primitives: scripted transport tests
and public reconnect/STOP scenarios qualify this boundary, while Deloxide qualifies the tracked
lifecycle paths around it and cannot observe those driver internals.

NATS delivery metadata borrows the immutable message and opaque acknowledgement subject. Requested
stream fields are decoded during one synchronous visit, with a stack-local `std::cell::OnceCell`
sharing the parse. The host evaluates deferred producers only for fields its programs read.
Typed field failures share an immutable, thin `StdArc` cause through retained snapshots; valid
and unread values allocate no failure state. This reference owns diagnostic data, with no mutable
protocol state or acknowledgement authority. The existing row-refusal map owns failures for read
fields; no task, record or branch stores the visit cache. Reply subjects stay in each retained
emitter envelope across retries, and ordered headers stay with their message. These paths add no
shared map, lock or publication protocol.
NATS transport headers share one immutable driver projection. Received headers borrow the same
frame allocation as their payload, including a zero-length payload; outbound headers own the
existing ordered vector and keep size admission ahead of wire encoding. Neither the Nervix
header visitor nor the driver's pull-control header reader constructs an indexed map. Typed SDK
map access can initialize a message-local `std::sync::OnceLock` projection; this is an external
SDK inspection boundary, outside those record and control paths and outside Deloxide's tracked
primitives. SDK authoring has an indexed copy-on-write view; both Nervix builders select the immutable
transport view and never mutate a published projection. Driver-owner allocation, ownership and
framing checks qualify this boundary; no concurrent map or new Nervix lock site is introduced.

The metadata, request/reply, header-order and TLS scenarios are registered for active, order and
stressed lifecycle diagnostics around the ingest groups and emitters. Deloxide does not observe
the driver, asynchronous waits or these message-local conversions; their production-owner tests
and bounded retention properties qualify those boundaries.

These paths may apply bounded backpressure and preserve required ordering. Their steady-state work
must not acquire a `Mutex` or `RwLock`, including a read lock, merely to discover configuration,
ownership, topology, a service, or a metric series. A read lock still changes shared lock state,
competes with writers, and can join an unrelated reader to a writer's delay.

A shared concurrent map synchronizes on every access, not only on `entry()`. `DashMap::get`,
`contains_key`, `len` and iteration take a shard's read side, and `get_mut`, `entry`, `insert`,
`remove`, `retain` and `alter` take its write side, whether or not the key is present; a borrowed
`Ref` holds its shard until it is dropped. A steady hot path therefore does not look an established
value up in a shared map at all, whether by borrowed lookup or by `entry()`. It retains the handle
it resolved when its task, branch, channel, or attempt was created. A shared registry serves the
cold paths around that handle: registration and first installation, where `entry()` gives racing
installers a single winner, replacement, teardown, and observers.

MQTT input retirement is a cold lifecycle path. It snapshots locally owned typed entrypoint
plans from the installed execution, releases the registry guard, stops the ingestor tasks, and
then performs replacement preparation and network cleanup; an entity swap cleans the preceding
sessions only once nothing else of it can fail, and a domain rebuild retires them best-effort. Each
connection has one mutable owner; simultaneous attempts are bounded by the declared ingestor
instance count, in a rebuild by the instances of every ingestor it replaces on that node, which
retire at once. What an instance owes its session is committed cluster state, which the node reads
into `RuntimeInner::mqtt_session_retirements` with each runtime state schedule application applies:
the committed debts by domain, what this node retired or paid of them by instance unit, and the
payments its instances wait to have recorded, one per instance unit. A unit start reads its own
instance's debt once and puts it behind the unit's host handle, whose `session_retirement` service
the instance takes once when it opens; whether it still owes the retirement is a field of the
instance alone, so no flag is shared with the host. An instance that retired its session leaves its payment in the
map and waits for its answer; the application's payment task, woken through a `Notify`, takes every
waiting payment, commits each through the leader and answers it. No record, batch or
acknowledgement path reaches the map, and no guard is held across a retirement's connection or a
payment's commit. Matching session
identities keep their broker state across instance-count changes. The public drop, topic-change
and unavailable-endpoint scenarios are registered for active, order and stressed lifecycle
diagnostics. MQTT sockets, asynchronous waits and concurrent-map internals remain outside the
tracked-lock detector; its lanes qualify only the tracked paths the surrounding lifecycle reaches.

After connection setup, an MQTT ingestor exclusively owns its pending SUBSCRIBE/SUBACK future.
Cancelling the caller's borrowed wait preserves the protocol exchange; terminal close drops it.
Earlier connection waits remain cancellable, and cancellation of a replacement keeps its retirement
debt. The registered production-owner Shuttle check explores cancellation, completion and close
through a controlled completion, without modeling a network. Scripted wire checks cover the
subscription refusal, granted publish and transport lifetimes. These asynchronous paths add no
tracked lock and remain outside Deloxide's detector.

Pulsar input retirement uses the same cold lifecycle boundary: it snapshots typed plans, releases
the registry guard and stops the exact ingestor tasks before comparing resolved subscription
identities and removing an unused owned subscription. Matching replacements retain their backlog. A
rebuild removes the subscriptions of every ingestor it replaces at once, one connection each. The
removals of one subscription that the broker refuses because another of them is connected try once
more when the others have ended, one after another, and each removal ends at its own ten-second
budget, that wait included. Entity swaps and drops remove one subscription at a time. The public drop
and replacement outlines cover running and passive installation in active, order and stressed
diagnostics, and the two rebuild outlines cover concurrent and shared removals in the ordinary ones.
No new lock, synchronization protocol or hot-path map access is added; the removals are futures of one
cold retirement, and broker I/O, asynchronous waits and concurrent-map internals remain outside the
detector's scope.

Transaction pause release is a cold control-plane lifecycle path. Application completion uses the
step's tracked impact recorder to recover an engaged domain pause before retaining its terminal
outcome. The public pause-release regression controls two leadership transfers and is registered
in the active, order and stressed lifecycle selections. The detector observes the surrounding
tracked acquisitions; asynchronous proposal waits and the test barriers remain outside its scope.
No new synchronization protocol or hot-path map access is introduced. A coordinator that adopts its
transaction's pause records it on the same tracked impact recorder before anything can end the
step, then drains and releases it on the existing paths. The public outline whose leader refuses a
model publication and the pause release after it, as a leader whose lease lapsed, joins the same
three selections on one and three nodes. Its saturated-log counterpart, which keeps an ordinary
command applying while its transaction commits, adds no tracked acquisition and stays outside
them; its owner test and public scenario cover it.

## Resource Upload Execution Ownership

Resource installation, imported-version installation, reconciliation and waiting retries share
one async mutex per typed upload key. The local execution registry counts live attempt leases
under the same entry guard that registers them. A lease is retained while its attempt waits or
holds the mutex; cancellation and every return path release it. The async mutex guard drops before
the lease, and the final lease removes the entry while holding that entry's guard. A later attempt
therefore either joins the registered mutex or creates one after every earlier attempt ended.
Cleanup never splits waiting attempts between two owners of the same key.

A recovery probe checks the mutex under its entry guard without waiting. A busy probe performs
one map lookup and creates no attempt lease; a successful probe registers its lease before the
entry guard is released. Retirement therefore cannot replace a mutex the probe has acquired.

This registry is a cold control-plane boundary, separate from the durable upload record. A deferred
or interrupted recovery retains its durable `Applying` state and can obtain a new local owner on
the next reconciliation. Local entries retain neither outcomes nor archive payloads and live only
as long as active or waiting attempts. The concurrent-map ledger records their disposal boundary.

The production-owner Shuttle check covers admission racing retirement, mutual exclusion of
waiting attempts, cancellation and complete removal after the final attempt. Its map and async
mutex operations are scheduler-visible; it makes no reference-count or weak-memory ordering
claim. DashMap internals and async synchronization are outside Deloxide's tracked-lock detector.
The surrounding installation and storage paths keep their existing lifecycle evidence; this owner
adds no tracked lock.

## Unit Allowance Transactions

`nervix-rate-limit::Limiter` belongs to one execution unit. Admission takes `&mut self`, and its
ordered clause vector owns every direct cell and keyed store. The mutable borrow excludes another
payload throughout tentative charges, the latest-deadline calculation, and commit or refund.
It adds no process-wide admission gate. No guard crosses an await; the caller receives the outcome
and owns any wait before another whole-payload check.

The direct GCRA cell is one selected `AtomicU64`, holding its epoch-relative horizon in
nanoseconds. Zero denotes the actual fully replenished horizon at the epoch. Governor updates
the scalar through a relaxed CAS loop; refund restores the exact pre-charge horizon under the
transaction's exclusive writer scope. There is no cross-location publication or reference-count
ordering claim. A failed later clause refunds every tentative charge, and waiting reports the
latest governor `NotUntil` among the clauses. Costs above any burst and a zero key budget have
distinct typed outcomes. An invalid charge shape or clock range is rejected before charging.

A keyed clause shards its `ExpiryMap` by the remainder of a 128-bit fingerprint. Its explicit
shard count and global `MAX KEYS` bound the store. Existing-key admission retains one blocking
shard guard; missing-key installation, capacity eviction, statistics and generation capture take
all shards in ascending index order. A one-shard lease never acquires another shard. The lease
keeps the governor cell protected until whole-payload commit or refund. New keys and eviction
remain tentative until commit. Accepted uses move the key to the shard's end with a globally
ordered visit ordinal; the least ordinal among shard fronts is the global LRU victim. Refused
payloads change neither retained debt nor LRU position. Visit reservation may leave ordinal gaps.
Expiry removes keys whose last accepted use is at least `TTL` ago; statistics expires them before
reporting active occupancy, and counts only capacity removals as evictions. All work is synchronous
and bounded by the retained entries, declared shards and clause vector; the store has no timer or
background task. The unit owner supplies nondecreasing monotonic observations.

Generations capture live debt and retained key ages with their LRU ordinals. Fully replenished or
expired state needs no retained horizon. UTC conversion preserves every field at the same anchor,
credits elapsed time once on recovery, and drops horizons or TTLs that have elapsed. Restoring
builds fresh stores and an epoch preceding the oldest retained use; malformed state is refused.

The registered Loom invariant `rate-limit.direct.exact-refund` drives the production cell with a
concurrent observer; its registered weakening clears debt instead of restoring it. The registered
Shuttle check drives production keyed leases through concurrent charges, refunds, eviction and
capacity observations at the exact TTL of two seeded keys, followed by a final expiry. It explores three participants with two attempts each;
it does not model governor internals or physical elapsed time. The Deloxide workload
`owner.rate-limit-keyed-transactions` reaches the tracked locks in `crates/rate-limit/src/keyed.rs`
in all four selections, including fresh keyed restoration. It observes tracked blocking locks,
not atomic ordering, UTC arithmetic or asynchronous waits. The concurrent-map ledger records this
bounded protocol. `just test-rate-limit-model` and `just test-rate-limit-diagnostic` select only
this package's registered records through the canonical runners; their evidence explicitly names
that scope and never constitutes whole-workspace qualification. Full CI model runners retain
their full inventories; Deloxide CI remains governed by the current execution policy.

## Remote ACK And Admission Owners

`just bench-remote-owners` measures registration, admission, Alive, ordered parking/resume and
terminal resolution with actual ACK roots at one and 64 rows per delivery, reports delivery tail
latency and the reclamation of what the node's total holds for them, and measures an empty sweep of the positions its deliveries
claimed beside the fixed position count. Its
authenticated frame probe sends three current Arrow rows, admits them, returns the exact terminal
reply and checks retired attempt counts. A separate 5,000-frame peer-owner probe completes while
another peer's protocol guard is continuously held and checks returned permits and memory, with only its
channel's watermark left charged. These
native probes also run through the existing benchmark smoke producer; local debug timings describe
their measured build and host load, rather than a production throughput guarantee.

Remote record correlation uses an immutable array of delivery and admission routing positions.
Each delivery generation owns its mutable rows under one short synchronous guard; a row's outcome
is independent of the other rows. Each side claims unused positions on demand and returns retired
positions to its own bounded free queue, preserving admission room when delivery positions fill.
Shutdown seals first claims before closing the queues and visits only positions that were claimed.
Deliveries with the same captured sweep interval share a clock phase (one second by default).
At a due tick the acknowledgement sweep reads each side's first-claim count and takes a guard only
for the positions below it, so a node that forwards
nothing takes none and a sweep's cost follows the positions its deliveries have used, not the
configured routing capacity (16,384 positions by default). The counts bound the scan and order nothing: a position's
guard publishes its correlation, and nothing relies on a sweep having observed a claim. A share
whose first claim races a sweep is seen by that sweep or by the first one after its registration,
so a share whose receiver run already ended still fails within one sweep interval. A sweep reads
the decision about each admitted share's receiver run from the transport's published live-node set
and the peer run its connections bound. Runtime
shutdown cancels the sweep task and waits for it. The task returns to its executor after every
sweep, because a sweep that overran its interval finds the next tick already due and that tick does
not suspend the task, so it observes the cancellation between sweeps and a sweep's guard count also
bounds how long a stopping node waits for it. A diagnostic
build pays for every one of those guards: the acquisition-order selection enters Deloxide's
process-wide detector on each tracked acquisition and release, and the nodes of every scenario in
one process share that detector, which is why a recurring pass takes guards in proportion to its
live work and never to a fixed capacity.
Record allocation reserves in the node's total, as transfer work, before creating its retained rows,
and a receiver batch watcher task takes the part of its delivery's grant that was charged for its
rows. A batch task multiplexes row progress and keepalive polls on its captured alive interval (100
milliseconds by default); each row and the single task have fixed charges, and hold no more than
those. The cadence remains shorter than a one-second ingestor ACK timeout while task cardinality
stays bounded by admitted batches. The task hands the rows' reports to the registering node's
[acknowledgement stream](interconnect.md#the-acknowledgement-stream) one after the other. The
stream takes them no faster than it writes them, so a row never prepares a send of its own: it
either waits for its next report, or keeps the report's place in line until the stream confirms it.
The task polls its rows only [within its cooperative
budget](execution-primitives.md#executor-and-clock-permissions), so a turn costs what the rows due
in it cost, however many rows the batch carries. Before admission, the
delivering side reports the batch's records alive from inside the delivery itself: the task that
runs the delivery races it against a timer of the committed alive interval and, each time the timer
wins, publishes progress on each record's own acknowledgement root. That adds no task, no
wait-and-notify protocol and no shared state beyond the node's installed acknowledgement timing,
and a delivery admitted within one interval publishes nothing. A batch that goes to its relay's owner
in parts is one such delivery, so each beat covers all of its rows until the owner admitted the last
part: the producer's shares of the rows in the earlier parts stay open until then, while the owner
reports each of those rows only until it answers it. When a route change moves the unit in between,
the producer's dispatch reports all rows of the batch in the same way until the new owner took the
rest.

Every owner of held work reports the acknowledgements it holds alive at the committed
`REMOTE_ACK_ALIVE_INTERVAL` in the same way: a delivery waiting for admission, a processor branch's
evaluation, checkpoint or inference, an ingestor's group, an emitter's buffered, staged, retried or
in-flight work, and a message-error route's buffered errors. Each owner keeps the node's installed
timing publication from its creation, the one its relay deliveries load the timing group they
capture from, so no beat looks up a registry or a shared map. A keepalive polls its held work
before it arms anything, so work that completes at its first poll reads no interval and arms no
timer; it reads the interval once the work is pending and keeps it until the work ends, as the
receiving side keeps the timing a delivery captured for that delivery's lifetime. An emitter's
recurring beat reads it as each beat is armed, and a message-error route's beat when it is first
armed and again after each beat fires or once nothing is buffered. A committed change therefore
reaches a running owner at its next keepalive, or its next beat, with no rebuild.

A receiver takes everything a delivery needs of its Data total as one reservation (an arriving
batch, within Data), while the delivery holds nothing of the total. The grant divides the
reservation between owners that never share a part: the body, whose own part also lends the room to
decode it, and the watches of the rows the delivery registers. The watches' part moves by value from
the grant through the delivery's admission to the batch task, which returns each watch's share as
that watch ends. No step after the grant waits for room, so a granted delivery never waits for
memory that another granted delivery holds, and the handover adds no lock, no notification and no
shared state beyond the total's admission state.

A sender takes everything a delivery holds of its node's total as one charge in the same way (as
transfer work, within Data and the Transfer Extra, and the Quiesce Extra while a quiesce holds the
sending unit), while the delivery holds nothing of the total: the encoded body, the records of the
rows' acknowledgements and the question the delivery asks its receiver. The charge waits in the
total's order inside the delivery's channel slot, and ends with the channel, its producer or the
delivery's admission bound. A delivery of several rows waits there for no more than the node takes
to decode one batch: a larger charge is taken at once or not at all, and the rows then go in
smaller deliveries. No step after the charge waits for room: the records are stored in their part,
the body is encoded within its part, and every ask sends the same question bytes. A body that
outgrows its part gives the whole charge back before anything is stored, and a body kept from the
batch's previous destination is kept only while the rest of the next charge finds room at once. A
new question, or a part of a batch asked for in parts, is written into the room its predecessor
held, which comes back to the delivery through a one-shot hand-off when the transport drops the last
handle of the bytes it sent, so no other waiter takes it in between. The allocation's drop sends the
room on that hand-off, or returns it to the node's total when the delivery no longer waits; the
production-owner Shuttle checks
`shuttle_a_room_comes_back_to_its_owner_and_never_to_another_waiter_of_its_class` and
`shuttle_an_owner_that_gives_up_its_wait_leaves_the_room_to_its_class_once` race the last handle's
drop with the delivery's wait, its giving up and another waiter. A sender whose grant the receiver
refused for capacity, or whose send failed in transport, waits on its own retry timer before it asks
again. Neither of those waits registers for a notification, so neither adds a wait-and-notify
protocol: each ends on its own timer, the delivery's admission bound, its receiver leaving
membership, or the cancellation of its channel.
The registered wire number selects the position, exact generation and row without a concurrent
map lookup. The process identity is checked before routing. Generation exhaustion seals the
position, and cancellation, timeout, terminal resolution and shutdown compete to take each row
once. The ACK tree resolves after the routing guard is released.

The class's queue serves in order, and its head takes every byte that returns. A charge may therefore
wait there only for what returns without any work behind it. A branch that evaluates rows from
another node is such work: it holds their watches, needs room of the same class to finish, and would
wait behind the charge that waits for the watches. What the node takes to decode a batch does return
without it, because each grant took that much beside the watches and gives it back once its batch is
decoded. `RemoteDispatcher::deliver_batch` keeps every delivery within that rule. It halves the rows
whose larger charge finds no room at once, until a charge finds room or is small enough to wait, and
sends the rows in order along the channel slot it holds, each delivery with its own records and
position. The rule adds no wait, no notification and no shared state: a charge that finds no room at
once leaves the class as it was. Rows whose body is longer than the sender encodes for one delivery
are halved in the same way.

The sender counts that charge before it asks for it. When the charge of a batch is larger than the
whole class, the batch goes in parts, each with a charge of its own. `PartsOut` keeps two of them
out at once, and the rows after them wait until the records of either returned. That wait is outside
the class's queue as well: a part waiting there would keep back the grants behind it, and with them
the answers its own earlier records wait for. The records of one delivery are one allocation, which
keeps a one-shot sender for the delivery that asked for their return. The allocation ends with the
last record, and dropping the sender ends the wait, however that record ended: by its outcome, by
the sweep that gives up the shares of an ended receiver run, or by the registry's shutdown. Asking
for the return and ending a record both hold the delivery position's guard, so a delivery that asks
too late learns that nothing is left to wait for. The production-owner Shuttle check
`shuttle_a_delivery_learns_that_its_records_returned_however_the_last_one_ends` races the request
with each of those ends.

Nothing says when a single record ends, so an answered row costs no notification. The wait measures
instead: it reads under the position's guard how many records of the two parts are out, waits one
committed `REMOTE_RELAY_TOTAL_TIMEOUT` for the return of either, and reads the number again. While
it falls, the wait goes on for another such time. When it stands still, the rows that wait fail, and
whoever sends them goes on with its next batch. Two parts out at once let a row be answered that
needs the row right after the cut. The limit ends the wait of rows that the ones before them need
without being able to reach them, such as the right side of a correlation whose left side alone
fills two parts.

The rows of a part can come back to the node that sent it, in a delivery that needs room held in
Data by those parts and by the unsent batch waiting behind them. `RelayPartsMemory`, one atomic
count on the node's transport, therefore holds how much of Data the node's parts take: each counts
its body, its question and its records from before it asks for its charge, the first two until its
delivery ends, and the records until their allocation ends with the last of them. A grant reads the
count once before it waits for its charge; while the count is nonzero, a multi-row delivery that
cannot fit in free Data (beside the larger of Data's total and the parts count) is refused for its
rows whenever free Data still exceeds the minimum fixed charge to decode a smaller part, so its
sender asks again for fewer. The count orders nothing, wakes nobody and reserves nothing. A grant
that reads it a moment too early waits as every other does, and its sender's next question is judged
by the counts of that moment.

Relay services retain the domain drain tracker resolved during construction. Received rows create
ACK roots through that handle; they never register or discover the tracker per row. Watchers read
the membership writer's immutable incarnation publication, so registrar retirement ends their
charged task lifetime without a gossip lock.

A watch receiving a registration from a newer run can precede that run's membership publication.
An observed earlier incarnation therefore leaves the run undiscovered; it never proves that the
registrar was replaced. Only an observed newer incarnation retires the registrar immediately. An
undiscovered run is reported to until its delivery's admission bound, and a previously seen run that
the live view misses is still reported to while membership keeps its node; the watch ends only when
membership removes the node or a newer run appears. The registrar owner tests check those decisions,
and the production watcher Shuttle check races a terminal root with publication of the matching
incarnation. This check models watcher decisions, not gossip or a network.

One authenticated peer transport owns its ordinary grant, attempt, channel, watermark and outbound
correlation collections. Connections and operation leases retain that owner. Its guard serializes
identity and ordering decisions for this peer; there is no node-wide actor or map guard in the
recurring protocol. The peer guard precedes the exact record guard, neither crosses an await,
and permit release remains possible while runtime borrows an admitted record. Ordered attempt and
grant retirement keeps cancellation effects deterministic. Cold binding and membership changes
publish routing through CAS. [Cluster Interconnect](./interconnect.md#bounded-correlation-and-peer-owners)
owns the capacities, grace periods and reconciliation deadlines.

Production-owner Shuttle checks cover delayed events against a reused position, registration against
shutdown, returned positions against the deliveries that wait for one, a sealed side against those
waits, turns towards a peer whose endpoint appears meanwhile, the transport's end against a wait for
a turn, admission waiter drop against a reply, the sweep that gives up a share of an ended receiver
run against terminal and Alive reports, a first claim against a sweep, a sweep that completes while
an unclaimed position's guard is held, body claim against cancellation, admission against peer
ending, a channel's next grant against the return of the outcome delivery of the attempt before it,
and another peer's progress while one peer holds its guard. The production admission choice has a
Loom model for one irreversible verdict; replacing its compare-and-exchange with an overwriting swap
must fail and replay. ArcSwap, queues and external semaphore internals remain outside that atomic
claim. Registered bounded Bolero sequences check complete verdicts, capacity and generation
outcomes. The `remote-correlation-lifetimes` sequence uses an independent sequential model to
predict registration identities and FIFO reuse before calling the production owner. It varies both
pools' capacity, receiver identities, attached and detached batch rows, admission receiver closure,
single and bulk admission by one of three receiver runs, Alive and sequenced parking/resume,
terminal replies, clear, a receiver run replaced or its node removed from membership, a refusal
for room in the node's total and shutdown. Every operation and every individual sweep checks exact root outcomes
and progress, drain and handoff counts, admission updates, per-receiver expiry counts, retained
memory and the positions ever first-claimed. Stale generations and non-record admission row
numbers are also checked through the public routing operations. This is sequential representation
evidence; the registered Shuttle checks above own races, and the runtime scenarios own the timed
sweep loop and its public delivery behavior.
The `remote-part-records` property sends generated batches in parts as a node with little relay
memory does. Whatever the rows, the receivers and the room, the parts' records add up to those of
the batch, one row more would not have fitted in a part, and a part's records return with the last
of them, however each ends.
Turmoil covers transport loss, retry, cancellation, reconnect and process restart within its
documented scope; public one/three-node branch delivery and producer-restart scenarios cover host
ACKs. External immutable-image faults remain separate evidence.

Deloxide applies to the new delivery, peer and record blocking guards and their acquisition order.
The active and order selections run the remote ACK scenarios alongside their existing workloads,
the lifecycle-stress selection runs their stress twins, and all three run the acknowledgement-sweep
owner test. It
does not model publication, async channels, network waits or the atomic verdict; a clean run proves
only the tracked acquisitions the diagnostic processes executed. Generated measurements and fault
evidence belong on the task, and a failed required attempt remains recorded.

Leading empty consensus append probes use management capacity. One task owns their replies and
the transition to an ordered data stream; subsequent empty commit updates stay on that stream.
Rejected probes end the input before data admission. This transition adds no shared map, lock or
memory-ordering claim. Native real-transport and public catch-up checks cover it; Deloxide does
not track these async network waits.

Consensus append setup consumes its caller's first request before opening the transport. The
caller owns the async retry and cancellation gate; the adapter retains and submits that request
once, without adding a lock or retry timer. Native admission and ended-input regressions exercise
this boundary, and the public three-node scenario checks paced failed setup while the surviving
quorum commits and the returning voter catches up. The test probe counts attempts and successful
opens in its existing blocking map. Deloxide does not track the request-stream or network waits;
the applicable Turmoil suite and real-process Chaos faults retain their separate claims.

## Relay, Transport And Ingestor Lifetimes

A producer binds to its branch's part of a relay once and keeps that part while it sends to the
branch, so no batch computes a partition or reaches a shared map. The part belongs to one lifetime
of the branch and stays in the branch's container on the node as long as the partition keeps the
branch or something uses the part ([Relay branch parts](#relay-branch-parts)). When another node
owns the relay's unit, the part keeps the one channel that the branch's producers on this node
share, with its sequence, and they take turns on it in the order they came. The channel belongs to
the route to that owner as well. A changed owner has a route of its own, so the next batch opens a
channel to it, while the routes and channels of the other partitions stay as they are. A producer
that ends gives back its turn or its place, and its unadmitted delivery is reconciled with the owner
before the channel is used again. A domain's terminal teardown ends every part of the relay on the
node.

A drop takes a runtime reader out of a relay by ending its registration as destroyed. The reader's
inbox decides under its own lock whether a batch reached it before that end. The batches it holds go
back to the drop, which releases their shares as done, and a batch that a sender brings afterwards
is released as done by the sender. So each share is resolved exactly once, by whichever side has the
batch when the reader ends. A reader whose task ends without a drop refuses what it has not taken,
and the source of each such batch hears that it was not processed.

A delivery from the relay's owner on another node names the readers it is for. One that names a
reader a drop destroyed here, because that owner has not applied the drop yet, counts as delivered
to that reader, so the share this node holds for it counts as done. The owner withdraws such readers
from the destinations of its relays when it applies the drop, computed from the revision it has
installed so that nothing else of the dropping revision takes effect early. It installs only a
withdrawal: a destination it would add, or one it would make attached, waits for the schedule
application that fences it. The channels of the destinations that stay go on.

Each relay on a node owns one atomic publication of the message ranges it holds. The live table has
one entry per stored batch, bounded by the places of its branches and the deliveries that are being
admitted. The readers that have not taken a batch share its entry, which the last of them releases.
The receiver publishes its range before it makes admission visible to the sender, so the sender can
release its copy. During a `DROP` that removes the relay, departing readers publish the returned
ranges before releasing their holds. Relay destruction closes the live table and takes the returned
ranges, so the report includes every batch captured by either step.

Channel gates serialize encode, sequence assignment and dispatch for that channel only. Gate waits
select cancellation, and transport admission retains its existing physical deadline. They do not
serialize unrelated branches or peers. A subscription snapshot selects only live advertised peers,
fenced by incarnation and interest version. Equal advertisements retain channels; changed selection
cancels the preceding subscription generation. Branch and destination registration copy only a
persistent changed-key path. Tables are never rebuilt for an established batch.

Transport targets publish immutable fixed pool arrays. A slot atomically claims one reconnect
worker for its lifetime and publishes its authenticated connection through `ArcSwapOption`. Leasing
reads these publications, scans the fixed class slots and retains the selected connection. The
connection registry serves registration, exact retirement and observers. Endpoint, peer or TLS
replacement cancels slots before publishing replacement handles; a changed DNS answer affects only
the next dial. [Cluster Interconnect](./interconnect.md) owns quotas, deadlines and delivery rules.

A fresh intake selects its domain publisher from an immutable persistent table. Executing tasks
retain the selected publisher and observe complete snapshots. Domain removal withdraws its table
entry; terminal shutdown clears the table after ending executions. Buffered error records similarly
send through the worker retained by the bound plan, with no failure-path discovery acquisition. A
record handed over while its worker retires is published exactly once: the worker closes its queue
and publishes every record it took, and one it did not take comes back to the row that raised it,
which publishes it at once. The Shuttle check
`shuttle_a_record_racing_its_workers_retirement_is_published_once_and_handles_its_row` races the two
over the production worker.

Ingestor polling writes a retained instance readiness scalar. Starting and ready may alternate;
retired is final, so a late poll or drop cannot change a replacement instance's readiness. These
scalar transitions and worker claims use relaxed atomic operations and publish no other data.
Shuttle checks production binding, refresh, retirement and polling races. ArcSwap internals remain
opaque; this delivery adds no cross-location memory-ordering claim requiring a new Loom weakening.
Existing memory-ordering claims remain with their owning models. Deloxide tracks the existing
sequence and route-task blocking locks; it does not track ArcSwap, scalar atomics or async channel
ordering gates.

`just bench-retained-channels` measures published versus retained branch selection, established
stream leasing and bounded branch churn. Its ordinary native bodies also run in `bench-smoke`,
whose shared native coverage producer prepares browser, guest and runtime dependencies before
instrumentation. The measured bodies retain the usual allocation assertions; their timing output
is workload evidence, not a portable latency threshold.

The resulting design uses four forms of ownership:

- Reconfigurable read-mostly state is built privately and published by atomically replacing one
  immutable reference.
- A task resolves stable services, state authorities, slots, and metric series when it starts and
  retains those handles.
- Scalar progress and counts use atomics with an ordering chosen for the contract they enforce.
- State that changes for every row or batch belongs exclusively to one task, branch, delivery
  channel, or ingestor attempt. That owner mutates ordinary collections directly: a task-local
  `HashMap`, `BTreeMap`, `IndexMap` or JSON map and its `entry` API are not synchronization, and
  exclusive ownership does not pin the task to an operating-system thread. When other tasks need to
  observe such state, the owner publishes an immutable value of it; observers never reach into the
  owner's collection.

A shared concurrent map is justified only for state that several owners register into or that
observers read across owners, and only while its accesses stay on those cold paths. Hot-path
synchronization that remains is an ordering fence or bounded protocol this chapter names, with the
exact key that scopes it and the capacity or deadline that bounds its wait. The
[concurrent map inventory](https://github.com/nervix-io/nervix/blob/main/tests/concurrent-map-inventory-ledger.md)
records every concurrent map on the data plane and its neighbours, how often each is reached, and
the disposition of every map that is still reached on a record, batch, remote-frame,
acknowledgement or steady-poll path. Until its named repair lands, such a site is debt, not accepted
design.

The [Data Plane](./data-plane.md) chapter defines payload, persistence, branch, and ACK semantics.
This chapter owns the concurrency contract for executing them. The [Cluster
Interconnect](./interconnect.md), [Domain Clock](./domain-clock.md), and [Shutdown And
Recovery](./shutdown.md) chapters remain authoritative for their respective distributed and
lifecycle protocols.

## Event-driven waits

Register for changes to every input before reading the inputs. A change between that first read
and the wait then wakes the waiter. Treat the event as permission to read the current state.
Keep one active pass and coalesce changes during the pass into one more read. Publish a result
only when it changes so a publication that wakes its own owner converges on the next pass.
A connector waits across its host boundary the same way: it takes a `HostAnnouncement` from the
host service that owns the input before it reads that input, and hands it back in
`IngestorResume::Waiting` for the host loop to wait on beside its stop and quiesce changes.

Wake on the publication the read uses. When an owner publishes one change in two places, one
after the other, an event from the first must not reach a waiter that reads the second until the
second shows the change. Otherwise the waiter reads the state before the change and waits again,
for a change that already happened. Raft publishes a change of leadership, vote or membership in
its server metrics and then in its complete metrics, which every reading of a node's leadership
uses. So the consensus topology watch reports a change only once the complete metrics show it. A
wait dropped in between, as when another input wins a `select!`, leaves the change to the next
wait. The production-owner Shuttle checks in `nervix-consensus`'s `topology_watch` explore both
cases.

A timer belongs in the same wait when time itself changes the answer. For example, compute the
instant a silent member becomes unavailable and wait for that instant alongside the member's
updates. After a refusal, wait for the signal that can clear it. For an external failure whose
recovery nothing can announce, the operation uses its own declared retry interval while a retry
is pending. Include child completion as an input and preserve every announcement the waiter
depends on. Committed state and typed interconnect messages carry live events. Give channels
declared capacities and keep the cooperative budget call in each loop. A node reads its files
again only when SIGHUP asks it to ([Node File Reload](node-file-reload.md)),
so no file reload watches or polls them.

A wait that keeps a future pinned across the passes of its `select!` polls that future only inside
the `select!`. Outside it, the wait awaits nothing that future may itself be waiting for, such as a
node's gossip state, which tasks take in turn: when the gossip state is released it is granted to
the first task waiting for it, and a pinned future that the wait no longer polls would then keep it
for good, with the wait itself and every other reader of that state behind it. The wait drops such a
future before it awaits what the future may wait for. The drain of an entity gate is an example: it
ends its watch of the required former owners before its last read of membership.

A step whose failure no input explains can still wait for an event. The publication of an observed
partition topology is an example. A slow disk can make it miss its deadline, and nothing announces
that the disk has recovered. Each try pauses ingestors, so a retry interval would pause them again
at every interval. The leader has the cluster go through what the failed try waited for instead,
with every ingestor running, and the end of such a rehearsal is the event
([Topology publication and its retry](#topology-publication-and-its-retry)).

[Declared timers](architecture-enforcement.md#declared-timers) describes the compiler check
and the one-site expectations that track existing polls.

### Measuring idle wake-ups

On Linux, `just measure-idle-wakeups 30 <pid> ...` samples the voluntary context switches
of every thread in each supplied server process. A voluntary switch records a thread yielding
or blocking. Its rate is a repeatable proxy for idle wake-ups and also includes legitimate
activity such as cluster health traffic. The recipe reports elapsed monotonic time, thread count
and the counter delta per node. It rejects a sample when the threads present at the two readings
differ or a counter goes backwards.

Use an ordinary release build on a quiet host. Record its revision, the host and kernel, and
use the same settings for comparisons. Start a fresh one-node cluster and a fresh three-node
cluster. For each, wait for the expected membership and readiness. Close the command client
and let the cluster settle for 15 seconds. Sample every node for 30 seconds with no domain and
no live session. Create and start one empty domain, close the client, and repeat the same settle
and sample windows. If the thread set changes during a sample, let the nodes settle again and
repeat that sample. Keep the command, topology and each node's result with the task's evidence.

## Publication Boundaries

An atomic publication is a complete immutable value. A writer derives the next value without
changing the published one, then replaces the reference once. A reader keeps the reference it
loaded for as long as it needs it and therefore observes either the complete preceding value or the
complete replacement. It never observes fields being changed in place.

Publication is a node-local visibility mechanism, not a durability boundary. The control plane,
runtime-state store, or gossip protocol still owns the source of truth. Runtime publication makes
one already-decided revision available to the data plane without putting its readers behind the
writer.

| State | Publication owner and scope | Reader contract |
| --- | --- | --- |
| Domain routing snapshot | Each domain retains one stable publication handle across execution rebuilds. Schedule application stages and replaces the relay services, schemas, parametrizations, materialized-state ownership, lookups, UDFs, codecs, signaling protocols, and the complete map of bound processor plans together. Each plan carries a typed identity and prepared VM and WASM artifacts for one installed node revision. | A task sees the old routing revision or the new routing revision, never a mixture of their fields. Long-lived tasks use a local pointer cache instead of returning to the domain execution registry per batch. Existing processor branches compare typed plan identities between batches; new branches resolve their template from the same published map. |
| Ingestor and reingestor programs | Schedule application installs the domain's decision-layer entrypoint plans inside its complete typed execution revision. An ingestor start binds its node filter and routes against the staged routing revision into one immutable route set before its connector opens. A reingestor start prepares the parametrized entrypoints of its routes and binds each input's source filter, its node filter and its routes before any entrypoint or input task starts. A running relay registers the consumer of a swapped-in input only after that. | Every ingestor instance, endpoint request and ingest group of one ingestor shares the same bound route allocation, and a reingestor input task owns its bound programs. Neither compiles a program on the hot path nor returns to the domain execution registry per batch. A reingestor start that fails leaves no entrypoint, task or registered consumer behind, so a relay never refuses attached delivery for a consumer that has no receiver. |
| Emitter execution plans | The decision layer prepares the domain's typed emitter and ordered source edges with lowered expressions from one schedule revision; schedule application installs them in that revision. Startup, swaps and relocation bind a selected plan to local mounts, schemas and UDFs; relay inputs are registered during those transitions. Remote consumer edges come from the same plans. | An emitter task owns its bound programs and emitter configuration for its lifetime. Per-batch work does not read the schedule or client Models; emitter retries reuse the typed configuration. A dynamic flush change sends only its new flush policy to the running task. |
| Error arms | The registry plans every list of error arms from the committed schedule. Domain installation binds each condition, and each `SEND TO`'s schemas, parametrization, flush contract, relay target and SET program, before tasks start. Schedule application publishes the complete bound lists with the routing state of one typed revision. | A failed record finds its list in the task’s retained immutable routing snapshot, which publishes the bound lists together with the routing revision, before running a VM program or delivery. A buffered route compares the bound plan allocation with its running delivery task; a replacement drains the preceding task and starts a task with the new target and cadence. |
| Node identity and remote dispatcher | The node runtime publishes this once after cluster join, when the authenticated interconnect and process incarnation are known. Relay boundaries created afterwards retain the same dispatcher handle. | Readers borrow the stable node identity, incarnation, transport, admission service, and ACK registry without a write-once lock or repeated name allocation. |
| Relay routes and readers | Each relay keeps one unit per partition of its parametrizer. A unit publishes its scheduled owner, its readers on other nodes and its readers on this node as three immutable values, and the relay publishes the readers of all its units as a fourth. Schedule and relay lifecycle operations replace such a value whole at their cutover points. | A sender that has its place or its turn passes the gates, reads the owner's route and the lists of readers, and stores its batch in its branch's part, so a reader that registered while the sender waited gets the batch. A change of the owner or of a reader holds the gates of the relays it touches, so it never meets a batch that is entering. An entity swap that fails gives each previous reader its registration back, with every batch that waited in it, before its gates open; the production-owner Shuttle check `shuttle_a_batch_held_through_a_failed_swap_reaches_the_restored_consumer_once` races a publication with that restore. |
| Installed partitions | Each node publishes the services of the parametrizer partitions it runs with as one immutable table, by parametrizer and unit, and the services a prepared revision sets aside as another, by epoch too. An installation, its rollback, the retirement of an epoch and a domain's teardown replace the table, and nothing else writes it. | An entry point that resolves a key, a node that takes in another node's batch and a partition owner's own scan load the table and keep the service for that one lookup. They take no lock and wait for no installation. |
| Work a branch has in motion | Each node counts, for each branch, the messages of the branch it still holds. The count is a part of the branch: the node's view of the partition keeps it in the branch's entry, and every task that moves the branch's messages keeps the handle it resolved when it was bound. Whoever passes a message on lets go of it only once the next holder has counted it. See [What a branch has in motion](#what-a-branch-has-in-motion). | The partition's owner asks each node for its counts when a branch's `TTL` seems to have passed, and nothing else reads them. Whoever resolves a record's key finds the branch's count with it, and nothing after that looks the branch up. |
| Relay branch parts | The first sender, delivery or reading task that binds to a branch makes the relay's part of it, in the branch's container on that node. The container tells the part what the unit's parametrizer partition decided about the branch, and the part leaves it with its last use once the partition has removed the branch. See [Relay branch parts](#relay-branch-parts). | `DESCRIBE RELAY ... WHERE`, the materialized reads of an unplaced graph and the console's dataflow graph read the parametrizer partition's branch table on their node without a lock. Whoever is bound to a part keeps it, so its further batches read no table. |
| Subscription interest | The cluster membership task rebuilds an immutable index from domain and relay to interested node incarnations and advertisement versions whenever gossip changes, or the runs the node's own probes find present. It lists the nodes gossip calls live and the present runs gossip lost. | A relay owner performs borrowed lookups in one published index. It neither formats gossip keys nor waits on the gossip mutex per batch. Subscription creation waits until every node that may own the relay, live by gossip or present by probes, has observed the exact subscriber incarnation and at least the current advertisement version before reporting success. |
| Clock installation | Each domain-clock lifecycle on each node publishes the complete missing, stopped, uninstalled, unpaced, or paced installation. | A read validates its bound lifecycle generation against one installation, then advances that installation's nondecreasing timestamp watermark atomically. A same-generation replacement retains the watermark; a different generation cannot be clamped by a stale reader. |
| Accepted clock progress | Each runtime domain publishes its newest accepted generation, tick id, logical boundary, and authority UTC observation through a watch. | The watch serializes comparison and replacement, so concurrent progress deliveries cannot regress the id or its authority UTC observation. Generation changes and stops publish absence. A session observer subscribes before reading, retains a sender for as long as its attachment lives, so removing the domain wakes it instead of closing its wait, and uses an execution snapshot only to add its serving node's logical reading to a tick frame. |
| Clock delivery attachments | The single clock controller publishes an immutable domain index, and each locally held authority publishes its accepted receiver attachments through its own watch. Each attachment has an exact incarnation, installed revision and cancellation lifetime. Replacement cancels the preceding lifetime before publishing the new target; authority replacement or removal cancels every preceding target. | A producer retains its domain slot and registers its attachment version before reading availability and membership. It checks that version under the attachment value guard before pruning; a concurrent attachment preserves its notification and causes a fresh observation. The read phase shares that guard: its first overlapping duplicate invalidates the snapshot without replacing the lifetime, and later or idle duplicates send no redundant notification. A delayed handler cannot replace an accepted newer incarnation. An attachment wakes only that domain's producer, and cancelling a retained lifetime ends its in-flight request or retry. Inactive committed members retain only bounded attachment metadata, one incarnation per member name. No record, batch or acknowledgement path reaches the attachment table. The production-owner Shuttle checks explore attachment, replacement and stop racing observation, plus stale availability snapshots and delayed handlers; watch and cancellation remain outside Deloxide's detector. |
| Committed domain installation | Each node's runtime counts its installations of the committed domain states through a watch. An installation advances the count only after it has inserted, updated, or removed every domain. | A session attach waits for the first count before it looks up a domain, so a node that is still starting never refuses a domain the cluster has. Because the count advances after the domains are in place, the wait never releases before they are observable. |
| Session leadership | One owner per node publishes leadership as the node observes it: the serving node leads, another node leads with the endpoints discovery established for it, or no leader is known. It subscribes to the Raft leadership watch and to the gossip live set before it reads either, reads the leader from the watch it waits on, works the value out once per change of either, and publishes it only when it differs from the published value. | Every session follows that one value: it takes the first value and then each later one that differs from the one it took last, so a burst of changes costs it at most one message per distinct value and an idle session does no periodic work. A session that ends drops its subscription. The production-owner Shuttle checks explore an election and the endpoints that follow it racing the owner's pass, a burst of announcements that changes nothing, and sessions that subscribe during a change or end while they wait; the async watch waits remain outside Deloxide's detector. |
| Application progress | Each node publishes its process incarnation's progress record through a watch. Its writers, the consensus applied revision, the runtime applicator and the domain clock installer, only advance a phase or record a runtime failure newer than the one it holds, and a write that changes nothing publishes nothing. The progress reports a node holds while it leads are a second watch over one map keyed by incarnation; each held report replaces it under the watch's lock, merging the incarnation's phases without moving one back, its failure without taking an earlier one, and keeping only the incarnations the availability view holds live besides the reporter. | A revision barrier subscribes to both watches before it reads the record or the held reports, so an advance or a report after that read wakes it. A node that installed a revision another node failed waits on the same barrier for that node's part ([Waiting for another node's part](command-completion.md#waiting-for-another-nodes-part)). The reporter registers on the record watch and the Raft leadership watch before it reads, and keeps one report in flight carrying the record it read last. No record, batch or acknowledgement path reaches either watch. The production-owner Shuttle checks cover a waiting barrier and monotonic merging of racing reports; the async watch waits remain outside Deloxide's detector. |
| Forced-recovery destination installation | A recovery subscribes to the domain installation watch before looking for its execution, and selects its matching node under the schedule application mutex. | The watch retains a publication racing the absence check; the mutex orders selection after graph construction, even when domain lifecycle publication occurred first. The existing preparation deadline bounds both waits. The mutex is released before checkpoint transfer and guest restoration. A production-owner Shuttle check explores installation racing selection; async mutex and watch waits remain outside Deloxide's detector. |
| Runtime-state assignment | Each state placement publishes one packed atomic binding containing its generation and capability. Replication roles are a separate immutable published snapshot. A running ingestor unit commits its domain offsets through a published originator, which a rebinding of the offsets replaces under their assignment barrier while the unit keeps running on its node. | A per-message operation admits itself, compares the exact binding it was granted, and proceeds only while that generation still grants the required capability. It never takes the assignment barrier. A commit loads the unit's published originator once. Only a commit that a rebinding refused takes the barrier, to load what that rebinding left the unit with: a unit that keeps running holds the successor, under which the commit proceeds, and a unit the schedule stopped still holds its own superseded originator and stays refused. |
| Ingestor quiesce decision | Each ingestor publishes the declared and pending modes, active causes, ingestor support, and derived intake decision as one value. Concurrent lifecycle changes derive their replacement from the current publication. | Polling and per-message intake make one load to decide whether to dispatch, suspend, skip, buffer, drop, or reject. An ingestor host retains its last observed publication across dispatch awaits; its change wait registers before comparing that publication with the current one, so an engagement or release in the gap wakes it. A loop counts the read it begins before it looks at the decision, which tells whoever suspends the ingestor [when it has stopped admitting](#when-an-ingestor-has-stopped-admitting). The retained-payload lock is reached only after the published decision selects buffering. |
| Backup state snapshot | Branch lifecycle publications, Kafka offset commits and WASM saves register on a per-domain atomic generation before changing their published state. After the domain is paused and drained, the owner waits until no publisher is registered and closes that generation in the same read-modify-write, which acquires what each former publisher released as it left. New publishers go on entering until then, because the ones the owner waits for can need their worker threads. A guest's save and a parametrizer partition that lets a moved key go are the exceptions: they first read a count of the cuts that have asked, and while there is one they await the announcement that it ended. The owner then serializes Kafka positions and branch lifecycle into the runtime state store and opens one database snapshot for those records and the domain's other checkpoints. After that it retains each guest save the store does not hold yet from memory, and opens a second snapshot for the stored ones. The closing RMW is in the release sequence that a publisher entering the next generation acquires. | A publisher that entered before the cut completes into the captured view; a publisher that enters after it waits for the next generation. An older periodic storage write cannot replace a newer forced publication. The backup reads the database snapshots off the record path and stages owned section bytes. A live backup does not close the generation and reports its weaker cut explicitly. It reads the guests after the offsets too, and an input's offset moves only after its guest has saved, so no archived save is older than an offset from the same owner. The server's Shuttle and Loom checks drive this production fence. |
| Restore state publication | The control plane stages checkpoints under a replicated authority, writing each chunk as it arrives into the invisible namespace of its generation, then admits one fixed-size storage job, validates a complete generation namespace and durably publishes its active pointer. It holds the consensus applied-state read guard through authority validation, synchronous storage mutation and runtime-handle clearing, and takes it again for each chunk. The state store reuses its existing latest-snapshot installation mutex for every staged chunk, pointer publication and bounded cleanup. A domain has at most one checkpoint in progress. The step that writes takes it out of its registry and puts it back, so the registry's own lock is never held across a write. Checkpoint jobs retain their selected namespace and validate it under that barrier; entity replacement and purge also select the active namespace while holding the barrier. | A newer applied generation and the release of the start gate require the state-machine write guard. Every node therefore replaces a whole state set before `START` is available, and stale coordinators cannot mutate a running restored domain. The store retains authority and inventory for exact retry and monotonic rejection. Database readers select pointer, header and chunk values from one snapshot, which retains its complete set across bounded deletion of obsolete namespaces and unreferenced active chunk sets. Publication runs on stopped-domain lifecycle paths. The admitted maintenance loop also follows running checkpoint replacement and purge under the installation barrier; record delivery adds no lock. |
| Metric series handles | Each relay, node, ingestor, emitter, or branch resolves its label set, internal series, and Prometheus child when its owning task or branch is created. | Recording uses the retained series directly. Counters update atomically; a histogram records through its already-resolved per-series accumulator without a registry lookup, key construction, or map guard. A node input folds a whole batch's delivery latencies in one kernel pass over the batch's high-watermark column before recording, so each latency series locks its accumulator and reads the wall clock once per batch rather than once per row, and its Prometheus child takes the batch in one flush. Whether a series was ever observed is an atomic flag set under that lock and read without it. Registration and removal stay on lifecycle paths. |
| Connector interaction handles | `EmitterInteractionMetrics` resolves the exact emitter unit's attempt, outcome, payload and lifecycle children at installation. `IngestorInteractionMetrics` retains its unit's read, settlement, lifecycle and intake handles by value. Endpoint bindings retain the same unit's request children. The decode-rejection policy takes its counter separately by value. | A scope guard observes one emitter publish or due commit outcome and duration, including cancellation. Ingestor observations and per-request outcomes use their retained children directly. Only lifecycle and observation code access the registry. Inspection clones handles and releases registry guards before rendering. Emitter history stays in the process. Ingestor retirement withdraws the selected unit's intake series while siblings keep theirs. Recording adds no coordination protocol or tracked lock. |
| Connector-declared events | Installation registers only declared enum identities, including zero-valued children. Connector construction retains the resolved counter. Emitter history shares its existing target registry; ingestor event history has an independent exact-unit registry so retiring read metrics cannot erase events. | Recording invokes one retained atomic increment, with no registry, clock, rate update, allocation or wait. Inspection clones handles before releasing registry guards, then samples cumulative totals into the existing rate owner. Sampling claims each new delta once with a relaxed atomic maximum; it orders no delivery or lifecycle decision. There is no new synchronization protocol or tracked lock, so Deloxide does not apply. |
| MQTT broker packet limit | Each MQTT emitter's event-loop task stores the Maximum Packet Size of every `CONNACK` its client receives, or the broker's silence about one, as one atomic scalar. A reconnect replaces it. | A publish loads the scalar once per record to reject a packet the broker would refuse before handing it to the client. The value stands alone, so relaxed ordering is its whole contract, and a record published before the first `CONNACK` is measured only against the protocol's largest packet. |

The Syslog stream ingestor gives each accepted connection its own decoder and one bounded intake
channel send. After decoding a frame, the connection completes that send even when a SUSPEND watch
change races a full channel; it observes the pause before its next read. An accept error removes
only the listening socket, leaving the connection tasks and channel owned by the same ingestor until
resume rebinds the socket. Ingestor close aborts those tasks. The registered Syslog Shuttle check
explores the full-channel handoff against a pause change. One-node and three-node Cucumber
scenarios exercise every listener. They check the delivered frame count through entity quiescence
and keep one connection streaming after an injected accept failure while the ingestor rebinds its
listening socket. The test-only fault channel enters through the ingestor plan and retains one armed
request until its selected listener acknowledges it. Another arm cannot replace an unobserved
request, and a cancelled accept leaves it available. No shared lock or map is reached per frame.

The Syslog frame carries its immutable peer metadata through that same handoff. UDP and TCP keep
their socket address inline; TLS frames share one connection-owned address and optional verified
client subject, decoded once after the handshake. Retaining a quiesced payload copies the complete
declared metadata row, so ending the ingested message cannot change its transport or TLS peer. The
ingestor's Shuttle check includes metadata preservation across the occupied-queue pause race. Its
async channel and watch, and the immutable metadata itself, have no tracked blocking-lock
acquisition for Deloxide to observe.

Restore storage qualification includes the store's cancellation, corruption, snapshot, queued
writer, active chunk liveness and many-key cleanup regressions in `just test-deloxide`,
`just test-deloxide-order` and `just test-deloxide-stress`, plus the public one-node and three-node `@restore_installation`
workloads, which `just test-deloxide-stress-restore` also runs under the bounded scheduling
disturbance, for large saves, many checkpoints, native lifecycle and Kafka records over 32 MiB,
active chunk replacement and purge, durable publication failure, restart and
delayed coordinators. The many-checkpoint three-node case includes one replica per state; its
one-MiB saves fit the replication operation's limit. Deloxide tracks the installation barrier and other
boundary blocking locks; Fjall's internal locks, async authority ordering and memory ordering keep
their separate ordinary, Shuttle, Loom and Turmoil checks. Measurements and diagnostic artifacts
are delivered to the owning task.
The registered large-WASM-handoff diagnostic scenario reaches replica installation and planned
handoff with two branch saves above that message limit. It exercises the state store's tracked
installation locks in the active and order selections, and its stress twin runs in the
restore-stress selection; the bulk stream's async waits and transport faults
remain outside the detector and have their own Turmoil and Cucumber evidence.

Materialized capture shares row carriers under the existing assignment barrier, together with the
revision, owner history and branch generation. Membership insertion and eviction use that same
barrier; ordinary updates of existing branches keep their existing admission protocol. Fresh backup
capture admits its bounded row-view metadata before allocation. Archive conversion stages one
identity/Arrow group at a time. Native loading bounds row-view metadata by Data. Its row metadata and the decoded columns it retains through installation are drawn from one
State Read share, which it waits for while it holds nothing of that class; a load that outgrows its
share gives everything back and reads the container again within the share it needed, so it never
waits for more while retaining earlier groups. Each section's bytes and its decoding scratch are
admitted together against the node's total. A container another node
transferred is written to disk as it arrives, and its load reads it from there like any stored
container. A load's first share is an estimate from the container's size, or, for a container
already in memory, a bound from its section lengths. Each group's branch keys are charged by what
they keep once decoded, and the load returns the unused part of its share when the snapshot is
open. A load waits for State Read before it takes any section working memory. A pinned database reader retains one snapshot and one
stored chunk through all section reads. Replica installation checks monotonic revision under the
existing exclusive assignment barrier before replacing any entry.

The interconnect's outer and nested rkyv receive decoders acquire overlapping memory only through
immediate admission. A queued reservation that needs the retained input therefore cannot form a
cycle with its decoder. A nested CPU job owns an independent charge for its encoded input as well
as its decoded-value reservation, so cancelling the request cannot leave the job's bytes
uncharged. Its private charged-input trait exposes a byte borrow with an explicit recurring
execution contract; both concrete carriers return their retained slice without synchronization.
Deloxide does not observe the asynchronous semaphore waits. The semaphore's waiting jobs sit
behind a tracked lock, so `scenario.snapshot-receive-admission` and its stressed restore twin cover actual
decode admission and completion in the diagnostic selections. The probe owns a fixed reservation
of the node's Bulk capacity except its 4096-byte receive allowance. A prior reservation's release
therefore cannot enlarge that allowance. Nonblocking attempts take the whole hold or none of it,
so the probe never queues a partial grant that could stop earlier work from releasing its bytes.
The fixture's quota acquisition is untracked; its focused owner regressions check prior-charge
release, the unchanged allowance and complete release of its hold. Queued callback cancellation uses
that existing semaphore owner without acquiring a new lock; the explicit cancellation interleaving
is covered by Shuttle. Explicit-poll owner regressions and public snapshot receive scenarios
cover refusal, release and complete-checkpoint recovery. The registered Shuttle check
`wire::admission_tests::shuttle_bulk_receive_admission_releases_held_input_and_cancelled_jobs`
executes these production decoders with a queued budget reservation and occupied CPU capacity,
checks the independent input charge after the outer envelope ends, cancels the queued decode and
requires a fresh complete decode with every charge returned. It makes no memory-ordering claim.

An answer frame one node sends another that is too large to encode inline waits for a data-path
permit instead of being refused.
`wire::encode_answer` races the encoding's wait against the end of the exchange it answers, and
`wire::decode_answer` bounds the decoding by its request's deadline; a duplex responder races its
answer stream against the initiator's reset, and a duplex receiver keeps its decoding until it is
dropped. A duplex stream holds every frame after its opening back the same way, in both directions,
for as long as the stream lives. Ending a wait drops the job, which returns its place in line and
its charge, or gives back a permit already granted to it; a job already running finishes its
bounded work first and then gives back its permit and charge.
The registered Shuttle check
`wire::admission_tests::shuttle_an_answer_waiting_for_a_permit_ends_with_its_exchange_or_takes_the_freed_permit`
executes the production encoder on a large answer with the data-path permit it waits for held.
While the permit stays held, only the end of the exchange can end the wait, so an encoder that
ignored it deadlocks the check. The freed permit racing the next exchange's end then yields either
the whole answer or the end, with nothing refused, and once the last job exits every job has given
back its permit and every charge is returned. An answer that waits for room in its memory class
instead ends with its exchange the same way, which the ordinary tests beside the check cover. It makes no memory-ordering claim. Deloxide does not observe these asynchronous
semaphore waits, and the queued cancellation they can cause goes through the existing semaphore
owner.

`RESUME` changes the domain to running at its archived lifecycle in the consensus effect that
records complete publication and releases the installation gate. No atomic field or memory
ordering in the capture epoch, assignment protocol or relay revision changed. Existing Loom
models continue to qualify their ordering; new Shuttle checks qualify branch membership capture,
replica revision races and publication before activation. Paused generators release their
admitted-work guard after flushing and reacquire it before producing more output.

Native restore conversion retains the immutable verified-description owner and its preparation
reservation while an admitted storage job streams the current checkpoint encoding into a staged
file, within the room the restore was promised before it read its archive. A checkpoint larger than
that room comes [in pieces](./backup-and-restore-architecture.md#checkpoints-in-pieces). The job
owns the file's room until the file closes or becomes a completed artifact, including cancellation.
Entry serialization and writes of the configured bulk chunk size check cancellation between bounded
units. Each bounded artifact read also retains its file and room in the storage job until it exits.
Local and remote installation write the converted bytes chunk by chunk into the target's state store
under the existing authority and installation barriers; conversion adds no lock to record paths.

Stored branch capture also retains one immutable database selection, opens only the scheduled
checkpoint, and streams it in cancellable bulk chunks into a staged file. Its admitted read-only
mapping and size index remain owned through each bounded conversion job; cancellation does not
release their memory or staging room before that job exits. Keyspace and window codecs
convert only the selected archive group. This adds no lock or publication protocol. Existing
capture and restore lifecycle locks remain tracked by Deloxide: the stored-branch scenario runs
in active and order selections and in the restore stress selection. Deloxide does not observe
the mapping, CPU jobs or async admission; ordinary cancellation/refusal owner tests and complete
Bolero byte comparisons cover those boundaries. The capture fence's Shuttle and Loom models
own its publication and ordering invariants.

The backup coordinator waits for each node's admitted-work counters to reach zero, then orders one
confirming force-flush generation across the cluster. A polled node starts a draining generation
only while its own counters show admitted work, as the shutdown drain's draining step does, so a
quiet domain's participants take the confirming generation alone. The generation's obligations use
the same atomic counters as shutdown; a parked `REQUIRED WAIT` batch stays visible separately and
cannot hold the cut open. Rows a window retains hold no share, because the window completed each
row's acknowledgement as it admitted the row, and the cut captures them as window state.

An atomic replacement gives consistency for the value it publishes. A transition involving several
owners still needs a protocol. Graph and schedule changes use quiescence and relay gates; clock and
state operations carry generations; subscription creation uses a visibility handshake. Publication
removes read-side contention without weakening those transition contracts.

The control plane classifies each committed schedule change and builds a complete typed execution
revision before handing it to the runtime. The revision keeps placement, state identity, handoff
fingerprint, and all node plans together. Runtime application reads that revision for incremental
swaps, relocation, remote consumer edges, and full or passive rebuilds. Application plans each
domain's change against the committed schedule that domain's execution runs, which it records after
every attempt from the source identities of the installed executions. A failed application's
retry, or a later revision, therefore applies incrementally to a domain the failed attempt had
already brought to its revision, and a stale revision cannot replace a recorded predecessor. Each
planned domain also carries that predecessor's source identity. A domain whose execution runs a
revision schedule application did not install has no recorded predecessor, and the runtime rebuilds
it instead of applying a delta against the wrong predecessor.

Schedule application prepares every changed local processor plan before publication. A preparation
failure leaves the preceding routing revision observable. Publication swaps the complete typed
routing snapshot with its installed execution revision. Unchanged processor specifications, schema
fingerprints and resolved parametrizations keep their exact plan allocation, including prepared
programs and compiled WASM modules.

## Retained Task Dependencies

An ingestor or emitter retains one atomic failure publication. An emitter's task and its retained
connector background task own independent failures within that publication: task only, connector
only, or both. Each failure contains its safe error and optional retry. A writer clears its own
failure through a read-copy-update of the current publication, preserving the other writer's
failure even when their transitions race. Healthy polls only read, and identical reports retain
the same immutable failure observation.

The failure selected for retry scheduling gives an active task retry precedence over a connector
retry. Otherwise an active connector retry stays visible ahead of a task error without a retry; with neither retry,
the task error takes precedence. This keeps publishing work visible to drains even when the emitter
buffer is empty. Reporting a task error without a new retry preserves that task's active retry.
DESCRIBE retains the whole immutable publication, renders both owners' errors when both fail, and
loads the selected retry's backoff and remaining wait from that same publication.
The registered TaskStatus Bolero property and production-owner Shuttle check cover independent
clearing, concurrent reports, coherent selection, both diagnostic owners and immutable retained
observations. These are publication interleavings; the primitive boundary owns its atomic
memory-ordering implementation.
Emitter confirmation guards retain one counter resolved at startup, and task teardown removes its
registry interest.

Emitter preparation measurements retain the existing interaction handle. Each buffer, prepared
store and write scope owns its gauge contribution and subtracts that contribution when it ends,
including cancellation. Replacement owners therefore cannot clear each other's work. These
observations add no delivery fence, wait, shared-map access or acknowledgment transition. The
Prometheus library's counters are observations outside the modeled protocol; ordinary owner tests
check their balance and public scenarios check preparation totals across retained retries.
During branch compaction, a temporary observation owns payloads still held by the moving iterator,
and the store owns the survivors already reinserted. Cancelling that future withdraws the
temporary contribution without clearing the surviving store's work.

Emitter outcome recording keeps pre-resolved counter children. A rejection-routing future owns
its local per-class accumulation and publishes completed settlements when that scope ends,
including cancellation. The classified rejection retains one error body, with the source position
and existing policy error intact. Retry observations receive the existing typed attempt decision
and count unresolved members after acquisition. A pending pool borrow retains its original start
instant in its guard through success, failure or cancellation.

Failure collection loads the current task's observation and samples the coherent `TaskStatus`
publication. The task's binding withdraws only its own source by identity through the publication's
read-copy-update operation. Ending a predecessor preserves a replacement's source; ending the
current task makes later samples zero even when an in-flight collection retains its earlier
snapshot. Registration publishes the source at task startup. Recording continues through retained
children and task-local accumulators; source collection belongs to inspection and metric scraping.
Ordinary owner tests qualify lifetime orderings, including collection across task end, and public
one-/three-node scenarios qualify the exported observations. Standard shared ownership and the
Prometheus counters remain outside modeled reference-count ordering.

An Iceberg emitter retains the first table's `FileIO` while replacing catalog metadata. Its storage
factory initializes one operator for the configured object-store root; data, manifest and metadata
files use that same initialized storage after refreshes, successful commits and ambiguous-result
reconciliation. This reuses the library's existing storage lifetime and adds no synchronization
protocol or shared map. The emitter task remains the sole owner of commit retry pacing.
Its declared `BATCH` file division measures Parquet bytes behind the node's data-path semaphore
before staging Arrow IPC segments; the emitter task still owns those segments and the one retained
carrier acknowledgement until their catalog commit. The permit wait and catalog I/O are asynchronous
and outside Deloxide's tracked blocking locks. The one- and three-node Iceberg file-bound scenarios
run in the active, order and lifecycle-stress selections to exercise the tracked host state beside
that staging and commit path. The restore-stress lane remains part of the required four-lane
qualification when this lifecycle changes, though it owns restore workloads rather than an
Iceberg-specific scenario.

Every pooled Redis or SQL emitter registers a wait slot once. The connector serializes its connection
borrows. A ready borrow writes nothing; the first Pending poll publishes its wait and owns a guard
that clears it on success, error or cancellation. Emitter destruction removes only its own registry
slot, so a replacement emitter's slot survives an earlier emitter's teardown.

A Redis command pool keeps its `POOL SIZE MIN` with one keeper task, which the pool's last handle
stops. Each connection the pool opens holds the pool's closure notification and signals it once,
when the pool closes the connection; a publish neither signals nor waits on it. The keeper
registers for the signal before it reads the pool's counts, so a closure after its reading wakes
the wait that follows, and a restoration holds checkouts of the same pool, so `bb8` accounts every
connection it opens for the keeper against the maximum. The notification and the pool's waits are
asynchronous and outside Deloxide's tracked locks; the registered Shuttle checks under
[Protocols and their checks](#protocols-and-their-checks) drive the production keeper.

Each command connection owns the task that drives its socket: the connection holds the task's handle,
which stops it when the pool closes the connection. The command connections of one Redis client that
trust the host each read its trust store, and share what the latest of them found: one immutable
value, published by pointer swap when a connection opens, which another connection shares only when it
read the same store. A subscription's configuration is made once, when its ingestor opens. No
thread-blocking lock guards either, and opening a connection waits only on the bounded executor, the
network and timers; the registered Shuttle check under
[Protocols and their checks](#protocols-and-their-checks) drives the production owner.

Each Redis Pub/Sub ingestor reads its subscription's socket inside the host's read, with no task or
channel of its own. The subscription keeps each read's progress, the driver reader's partial reply
and the unwritten part of an idle probe, so a read the host cancels loses nothing and the next read
continues it. Suspend and close drop the subscription with its socket. Tokio I/O is outside
Deloxide's tracked locks; ordinary owner tests cover binary payload order, cancelled reads,
oversized messages, protocol setup and probe outcomes. The public
BUFFER, DROP and idle recovery cases also run in the active, order and stressed diagnostic
selections to exercise the existing tracked host controls. No new tracked-lock owner or custom
memory-ordering protocol is introduced.

Postgres and MySQL borrow once per bounded insert and retain that connection through any
record-error isolation. Isolation therefore takes no second pool wait behind another writer.
The connection returns before the next insert or retry backoff. The MySQL public contention
scenario exercises the real driver and database; these external asynchronous waits are outside
Deloxide's tracked locks and the model checkers' coverage.

A Snowflake emitter has at most one write open, and one of its client's request places for it. It
always waits for the place before it waits for memory, so an emitter that waits for a place holds
no memory that the emitters in front of it need. It gives both back together when the attempt
ends. Both waits are asynchronous and outside Deloxide's tracked locks. The check of emitter row
writes under [Protocols and their checks](#protocols-and-their-checks) drives the host's side of an
attempt that is cut short, and public scenarios cover the turns that emitters of one client take.

A MySQL pool keeps its `POOL SIZE MIN` with one keeper task, which the pool's handle stops. The
keeper holds no lock and waits on no notification: after each `pool_maintenance_interval_ms`
delay (one second by default), it reads the driver's count of established connections and, below
the minimum, awaits the driver's checkouts one at a time,
holding each until its pass ends, so every connection it opens is one the driver accounts against
the maximum. These external asynchronous waits are outside Deloxide's tracked locks and the model
checkers' coverage; unit tests drive the production keeper over a stand-in pool on a paused clock.

Generators retain the domain acknowledgement tracker. Ingest executions, groups and endpoint
bindings retain the same domain/ingestor tracker pair. Task and branch metric handles retain the
exact placement's dirty mark. Client batch outcome counters, quiesced payload counters/gauges and
subscription drop counters retain their Prometheus children, including every declared outcome
label combination, so recording resolves no label set. Persistent-command refusal counters resolve
their four reason children at node metric registration and increment those retained handles when
the application refuses admission. Completion, background recovery and follower consensus
application do not record those events.

Subscription generations also retain the node's executor and pass it directly to predicate
evaluation. Executor admission continues to own permit and memory bounds for extension calls.
The admission benchmark also constructs the current emitter context, resolving its routing,
metrics mark, status publication and confirmation counter before the timed encoding runs.

Each unit of a handoff entity has one immutable coordination-owner set and notification owner.
Tasks retain that unit's slot across repeated freezes. A watch registers before reading the
publication; engagement and release replace it before notifying. Concurrent owners derive their
replacement with the primitive publication boundary's reference update. Domain removal drops
registry interest.

Domain-clock publication contains lifecycle pause, generation and start-point observations alongside
its installation. Ingestion reads admission and time from that one publication; Kafka offset polls
read its generation; generators, processors, materialized relay tasks and subscriptions use the
clock or lifecycle handle bound at startup. Each WASM state retains its unit assignment slot,
which publishes state identity and checkpoint execution/replica owners together. A generation
replacement or removal therefore fences a save without a runtime registry lookup.

Clock authority reconciliation binds a producer to its locally installed mapping, generation and
authority fence before starting it. Each node's domain clock owner installs a committed
authority-only reassignment ahead of graph installation. Each installed domain records the
committed revision of its lifecycle, which keeps an older graph installation from restoring a
superseded fence. A graph installation held on a departed node therefore stalls neither the
replacement authority nor a receiver. Each remote delivery loop starts after its receiver
attaches with its installed-clock phase for that revision. An obsolete producer still retires
before its successor starts, and a leader proposes an authority that did not commit again on a
fixed interval instead of waiting for the next state change. The takeover Cucumber scenarios in
`domain_clock_contract.feature` exercise this ownership path in the active, order and lifecycle
stress Deloxide selections; their async installation, watch and transport waits remain outside
tracked-lock detection.

Force-flush participants retain a private idle, available or closed scalar. Idle and already-claimed
polls acquire no coordinator mutex. An available indication enters the mutex, which remains the
sole authority for generations and claims. The coordinator visits participants in participant-ID
order when publishing readiness, so deterministic replay sees the same sequence of scheduling
points. Publication of a request precedes the watch wakeup;
claim release makes the obligation available again. The relaxed hint publishes no data from another
location. Watch synchronization and ArcSwap ordering belong to opaque primitive dependencies;
this change introduces no Nervix cross-location memory-ordering claim. Production Shuttle checks
explore generation publication, claims, release and close, and the idle regression counts actual
coordinator acquisitions.

The status and freeze transition contracts have registered Bolero sequence properties. Status
observers and freeze registration/release have production-owner Shuttle checks. `just
bench-task-handles` records raw same-host timing and allocated-byte samples for the repaired paths.
The [retained task handle measurements](https://app.clickup.com/t/86bc9v74y) record the measured
operations, host, samples and limits.
The concurrent map inventory records their lifecycle registration, observation and teardown sites.

### Server endpoint intake

`EndpointIntakeRoutes` owns one immutable table. It holds the published routes by host and path,
each with the one domain that owns it, that domain's definition and the seats of the ingestors it
reaches, all of them that domain's. A hostname belongs to one domain, so a revision declares each
host and path for one domain; where state from before that rule holds two, the first in name order
owns the route, and a route that stays as it was keeps its owner. Beside the routes the table holds
every seat whose ingestor goes on, whether a route shows it or not, with the definition its
connections opened under. A seat goes on a route only once the route's owner is the ingestor's
domain. Definitions and seats change apart. A revision publishes
what all domains of the node declare in one step, at the end of the pass over them, and an
ingestor's bind, hand-over or end changes the ingestor's own seats. The table derives from both
what a route reaches. No route keeps a seat its definition no longer names, and no teardown, retry
or called-off stop brings back a definition that the installed revision does not make. A passive
execution declares nothing for the publication. The listening socket remains present on every node
independently of this table.

One change spans the table and the seats it lists, so changes take turns on a thread-blocking lock
and each starts from the previous one's complete result, preserving unrelated domains and ingestors.
The lock is a leaf: a change waits for nothing and takes no other Nervix lock while it has its turn.
Requests and connections never take it.

A hostname that the installed revision gives to other domains can stay with its previous owners for a
while. The plan names it as held, with the domains that are parties to the change, the ingestors that
answer it now and the ingestors of its next owners
([Hostnames That Pass Between Domains](./execution-plans.md#hostnames-that-pass-between-domains)). The
publication that installs the revision keeps on it the routes its parties had. The next owners'
sources bind in the table and reach none of them. `switch` then replaces the whole route set of every
held hostname whose next owners all have a live source, again in one publication, so a request finds
every path of the hostname in one set or in the other. A request or connection that resolved a route
before keeps the seats it found there and never reaches one of the next owner's.

The publication that ends a failed pass names the domains that do not run the revision yet, and the
hostnames that pass to or from one of them ([Installation And
Publication](./execution-plans.md#installation-and-publication)). Such a domain keeps its routes. On
such a hostname every domain it passes between keeps its own, and an ingestor that the revision
brings to the hostname reaches none of them. No hostname is prepared, so `switch` finds none before
a pass succeeds. All other routes follow the revision at once.

Endpoint definitions carry `EndpointKind` into activation. The installed route carries the
corresponding kind and request handling state. WebSockets routes can carry a prepared signaling
protocol beside the seats of their ingestors. A Prometheus endpoint owns one lock-free
`PrometheusExpositionRegistry` (`ArcSwap<Vec<RegisteredCollector>>`) on each node, shared by the
route's hostnames, introducing no new lock site on either the emitter hot path or the scrape path.
Each bound `PROMETHEUS EXPOSITION EMITTER` owns its series map (`HashMap<Vec<String>, SeriesHandle>`)
of single-series handles exclusively in its emitter task — never `prometheus::MetricVec` — and
republishes an immutable `StdArc<Vec<SeriesHandle>>` snapshot through
`nervix_primitives::publication::ArcSwap` only when a series is added. Closing or dropping the
emitter clears its snapshot and unregisters its collector via `rcu` before subsequent scrapes read
the registry. A scrape retains that route, loads the registered collectors and per-emitter snapshots
without locking, and encodes the gathered `MetricFamily` values with `prometheus::TextEncoder`.
The route-table and acknowledgement Shuttle checks exercise the publication and intake owners for
HTTP and WebSockets, and `nervix-connector-prometheus`'s three registered Shuttle checks
(`shuttle_scrape_interleaved_with_writes_and_first_series_never_observes_partial_snapshot`,
`shuttle_unregistration_racing_scrape_never_exposes_ended_emitter_family`, and
`shuttle_drain_finish_close_and_alter_reregister_racing_scrape_never_exposes_stale_or_duplicate_family`)
verify snapshot publication, unregistration, drain, and `ALTER` re-registration racing concurrent
scrapes.

The table also records whether a revision installed it since the node started or the runtime last
cleared it. The first pass that succeeds marks it installed: after a failed one, a missing route may
still belong to a domain the pass did not reach. A request reads the route and that state from the
same load. A published route is served whatever the state. A missing route is unrouted, answered
with 404, only in an installed table; before installation it is uninstalled, answered with 503.

An HTTP request resolves one route using borrowed host and path keys; only uppercase hosts need a
normalization allocation. A WebSocket retains the resolved route and its signaling protocol from
upgrade through all later frames, including signaling data frames. Readers share the route
allocation and borrow its prepared intakes; they do not clone route vectors, programs, codecs, or
sender maps and do not return to a concurrent registry for each frame.

The signaling engine hands accepted data to the endpoint's per-connection intake through
`WebsocketSignalingHost`. The intake keeps the frame charged while it waits for the answer and
can service the same socket while a pause holds the frame. The route-table, acknowledgement and
pause Shuttle checks exercise the downstream owners. The endpoint scenarios exercise the socket
handoff and responses.

An ingestor has one seat on each route it reads. A seat is an allocation of its own, shared by every
table that lists the route, and it publishes through `ArcSwap` who has it: a source of the ingestor,
the stand-in such a source leaves, or nobody. The ingestor's sources take the seat in turn. A
request or a connection that resolved the route holds the seat, so it reaches whichever source has
it when its body or its next frame is complete. The seats and the ingestor's quiesce control have
one lifetime, the ingestor's on this node, which no single source ends.

Each source's intake lifetime owns a `TaskTracker` for request handoffs. A request reads the seat,
registers a token with the intake it finds there, and then checks that admission to that tracker is
open. The count and closed bit share one atomic state, so a close either counts the handoff or
refuses it. A source gives its seats up before it closes. Whoever a closed source refuses therefore
reads the seat again and finds what followed, and one that finds the same closed source there was
cut by an enforced stop, which leaves nothing to follow. The end of an ingestor vacates its seats,
closes the admission of whoever had them permanently and withdraws them. A vacated seat takes no
later request, including after a replacement with the same identity starts. Configuration withdrawal
removes the route, while ingestor withdrawal retains the endpoint definition so it can report
unavailable intake.

A request or a frame borrows an intake at every seat of its route before it dispatches to any. A
vacated seat takes no part: the ingestors that are left decide what the client is told, and with
none left it is refused.

A payload that waits out a pause waits in the quiesce of every ingestor it was dispatched to, and
one of these can end for good meanwhile. The end says which of two things happened. A stop leaves
the ingestor in place without the payload, so its refusal counts in full and the client sends the
payload again. An ingestor that gives its input up, as when a statement drops it, is owed nothing
any more: its refusal counts only when no other ingestor of the route is left to tell the client
what became of the payload. Counted beside the others' success, it would have the client repeat a
payload they delivered.

A source that stops hands over: a stand-in takes its seats, and then the source closes. The stand-in
is a lifetime of the same identity whose intake holds the ingestor's quiesce control, request policy
and counters, never its graph: what it admits the quiesce decides, retaining it in the pause buffer
or refusing it as the mode declares, and nothing it admits is dispatched live. For broker push
ingestors (`NATS SUBJECT`, clean-session or QoS 0 `MQTT TOPIC`, `REDIS PUBSUB`, `SYSLOG`,
`WEBSOCKETS`, `ZEROMQ`), `BrokerListenerReplacement` similarly parks the live listener across graph
copies—including `ALTER ... INSTANCES` layout swaps on surviving units—either reusing the socket
directly when client and subscription identity match or keeping the previous MQTT client subscribed
and buffering until the replacement client completes `SUBACK`, then draining with `UNSUBSCRIBE` and
`UNSUBACK` before closing. While a connector holds an active broker subscription, a suspending
drain (`DepartingUnit`, `OwnershipHandoff`, `Shutdown`, `DomainStop`) counts that subscription in
the quiesce read count until unsubscribe-and-drain finishes and hands off every pre-unsubscribe
message. A request that resolved its route while the source ran and completed its body after the stop is decided the same
way. While no cause holds the quiesce, because the pause has ended or there was none, a request or a
WebSocket frame the stand-in takes waits in the pause buffer for the ingestor's next source, and
`REJECT RETRY AFTER` refuses it with the declared delay. Such a request can arrive after the next
source's replay loop found the buffer empty, so that loop registers for the buffer's retention
notification before it looks at the buffer again and never misses one. That next source takes the
stand-in's seat when it binds, without ending the stand-in, and its replay delivers what the quiesce
kept, including what a request still holding the stand-in left there.

A source that the node's termination cuts off closes without a stand-in. No statement replaces it, so
nothing would take what a stand-in kept, and its clients are turned away instead.

A connection goes on with the source that takes its seat. Its frames stay in order: it hands one
frame over at a time, the quiesce keeps frames oldest first and counts one that is out for delivery
as kept, and a source takes a frame live only while the quiesce keeps none.

A frame can wait at several ingestors of its route, and each resumes on its own. All of them share
one decision about the frame, an atomic that leaves its open state once. The first ingestor that
takes the frame sets it to taken, and the others then keep it until they deliver it too. A client
that sends its next frame sets it to called off, if no ingestor was first, and then none delivers
the frame. The client is therefore told to send a frame again only where no ingestor delivers it.
The decision carries no data and guards none: the payload stays with each quiesce's own claim.

A connection stays only with the terms it opened under. Where the ingestor's next source replies to
frames otherwise than the one before it, or a revision or the switch of a hostname gives the route
another definition, such as another signaling protocol, the ingestor gets another seat on that route.
The table that lists the new seat is published first, and only then does the first seat send its
connections there. A frame that reaches the first seat is then refused for the whole route, so no
other ingestor of the route takes a frame whose sender will send it again, and its connection closes
with 1013. A client that connects again at once finds the new seat. On a route the ingestor's next
source does not read, the stand-in gives its seat up. In both cases a request that is already on its
way through the first seat still reaches the quiesce, whose payloads the next source replays. The
end of the last ingestor that replies to a connection's frames changes its terms as well, since
nothing would answer its client: while ingestors that send no reply are left on the route, its next
frame is refused for the whole route in the same way.

The ingestor's end removes its quiesce control, which discards what it kept, and ends its seats,
whoever has them. That happens when a statement drops the ingestor or replaces it with another
entity, when an applied schedule no longer runs it on this node, and when its domain stops or goes.
An ingestor that ran on only for a hostname its domain gave up ends once the hostname passed on, or
as soon as its copy stops. The expiry of an entity hold only releases the quiesce, so an alteration
that outlasts its hold loses nothing the quiesce kept. That is the rule for [every ingestor
unit](#what-a-pause-keeps-for-the-next-copy). A paused domain's rebuild leaves the domain's routes
published from the stop of its execution to the publication that ends the installation. That one
keeps a stand-in as long as the domain declares one of its routes, and ends it otherwise. A rebuild
that ends without installing withdraws the domain's routes as a stop does and leaves each ingestor's
quiesce, with what it kept, to the attempt that follows it. No attempt follows once the schedule
lacks the domain or the ingestor, so applying that schedule ends the quiesce.

The unit that stops its source waits for the closed tracker to empty before stopping its routes. An
admitted request holds its token through decoding and the handoff to those routes. A request
retained in a pause buffer gives ownership to that buffer. A response still waiting on a graph
acknowledgement has already released its handoff token. That wait belongs to the request, not to the
source that delivered it, whether the source took the request live or replayed it from the pause
buffer: an ordinary stop of the source leaves the answer to the graph, and only an enforced stop,
the node's shutdown or a handoff of the ingestor ends the wait as interrupted. The stop waits on the
tracker without a deadline of its own. An enforced stop or the limit of node termination can
interrupt the remaining handoffs. A planned retry follows the same upstream-first order as the first
attempt. The route publication and handoff tracker are volatile data-plane state.

The token only keeps the routes alive while their unit ends. A drain that decides whether the unit
may end at all, such as a domain's graceful stop, waits for the request through the item of the
ingestor's work the request holds for the same time ([Node quiesce
accounting](#node-quiesce-accounting)).

A stopping domain's routes are withheld once its intake holds. The publication of the revision that
stops it leaves the domain's definitions out and keeps the seats of its ingestors in the table
without ending them: a request that resolved the route before keeps the intake it borrowed, so work
it admitted finishes, while a later request finds no route and is answered 404. The stop's teardown
ends those seats with the domain. The revision that calls the stop off publishes what the domain
declares in that revision, with every seat that has not ended, that of a source bound meanwhile
included. An endpoint dropped since the stop began does not come back. The routes come back also when
that pass fails on another domain. If it failed before the stopped domain's turn, the ingestors still
hold their intake, so a request is answered 503 until a pass gets that far. Each route keeps its
seats in the order the table created them, so a seat published again returns to its place and an
ingestor keeps its place through its next sources. An interrupted handoff makes the shared HTTP
result uncertain. Otherwise the first failure stays that of the earliest acknowledged ingestor's
seat.

A request dispatches all bindings of its resolved endpoint concurrently before waiting for their
combined result. One binding's downstream ACK cannot gate delivery to another binding. The
production fanout and request windows have a Shuttle check that withholds both consumer ACKs
until both bindings start, completes them in reverse order, and checks independent permit release.

An acknowledged endpoint intake owns one semaphore window, created from its typed positive count.
It tries admission once and holds the borrowed permit through graph ACK/NACK, its absolute
physical timeout, or interruption. Once the request has handed off its records, a separate wait
observes shutdown or ownership handoff through the quiesce owner's register-before-read publication
wait. A routine intake close lets the graph resolve its existing acknowledgement root. Resumable
pauses also preserve that root. Completion ready in the same poll as an interruption or deadline
wins. Otherwise the response reports the unavailable outcome and releases its slot. Listener
admission shutdown can also end the wait. Response slots and acknowledgement roots stay in memory.
Dropping a request releases its permit. The graph can finish admitted work afterwards, so a
sender's retry can duplicate effects.

Registered Shuttle checks drive this production window with scheduler-visible ACK and deadline
events, assert exact capacity and independent completion order, race ACK against expiry, and
resolve a retained lifetime while preserving its replacement. Semaphore, cancellation-token and
network waits are asynchronous and untracked by Deloxide. The tagged one-/three-node endpoint
scenarios join the active, order and stressed lifecycle selections and reach the existing quiesce,
entity-gate and root-lifecycle blocking owners and the lock the route table's changes take turns on;
the restore selection retains its existing scope.
The bounded outcome-body property checks the public projection separately.

Unit regressions and a registered Bolero property exercise the production owner, its seats, retained
lifetimes and what one request or frame borrows across a route. The property generates sequences of
whole revisions, failed passes, held hostnames, switches, binds, hand-overs to a stand-in, stops and
endings, with sources and definitions whose terms differ from the ones before them. After every step
it compares each route with a reference that keeps only the facts and derives the route anew.
Shuttle races a revision's publication with requests for two routes of a hostname, a switch with the
same two requests, a switch with the end of a next owner's source, a hand-over with a switch, a
switch that ends a connection with its next frames and its return, unbind with admitted requests and
replacement, a hand-over with a request and with a frame that hold the stopping source's seat, a
rebuild with a connection that follows its ingestor through it, a source on other terms with a
connection that closes and opens again, the end of a connection's only replies with its frames, each
of which reaches every ingestor or none, domain teardown with retained routes, a stopping domain's
withdrawal with a retained request, and the publication that calls a stop off with an unbind.

Further Shuttle checks drive the table together with the quiesce. One races a request the quiesce
let in live with a pause that publishes itself in the domain's clock before the quiesce engages, so
that the request takes its ingestion time wherever the pause lands. One races a request a stand-in
keeps after the quiesce ended with the next source's replay loop, which it always wakes. Two race a
connection's frames, with and without replies, with the replacement of its source inside a pause and
outside one, the next source's bind and its replay, and find each frame delivered once and in order.
One races a frame that waits at two ingestors with the drop of the first and the resume of the
second, which alone delivers and answers it. One races the call-off of such a frame with the resume
of both, and finds it delivered by both or by neither. The checks of
`src/runtime/ingestors/endpoint_shuttle_tests.rs` race a domain's stop, graceful or enforced, with a
request on its way into the graph, let in live or replayed after a pause.

All of these checks treat publication operations as opaque scheduling points. The order the route
table relies on, a seat's next occupant published before the previous one's closed bit, lies inside
the publication and task-tracker implementations, and Loom does not model their internals. The
intake's one memory-ordering claim, the [endpoint request admission
fence](#endpoint-request-admission-fence), has a model of its own. Listener ownership and network
primitives retain their existing contracts. The whole-node simulation passes a hostname on at a node
that returns while the cluster's progress reaches it late or its leader changes ([Whole-Node
Scenarios](./interconnect-simulation.md#whole-node-scenarios)). Public scenarios cover one and three
nodes. The external chaos `endpoints` workload qualifies this owner against immutable images in the
smoke and soak suites, and `hostname-handover` holds a returning node to one whole route set at
every moment. The inventory ledger records the routing measurement and verification evidence.

## Emitter Construction Observations

The scenario injector's `observed_emitter_opens` map contains only explicitly observed emitter
names. Arming and inspection are harness operations; emitter composition increments the existing
entry at its cold construction boundary, releasing the guard before opening the connector.
Publication, acknowledgement and retry scheduling read no counter. A scenario retains one scalar
per armed name until its injector ends. This observation does not supply protocol ordering or
concurrency evidence; production-owner checks and public delivery assertions keep their own
contracts.

## Control Commands Beside Data Work

A runtime owner serves two planes that want opposite things. Its control commands are light and
rare, and someone waits for each answer: lifecycle steps, checkpoints, handoffs, resets,
partition-move steps, inspections and stops. Its data work is heavy and backpressured: batches,
branch builds, restores, encodes and decodes wait for a CPU permit or for room in a
memory class whenever the node is busy, as [Execution Primitives](./execution-primitives.md)
requires.

So a command never triggers heavy work by blocking the answers to its owner's other commands. Heavy
work a command needs runs on the owner's data side, and the command is answered when that work
completes, while the owner keeps answering its other commands. The owner never refuses that work to
stay responsive either: the work still waits for capacity, and only the other commands stop waiting
behind it.

The schedule applies an emitter's flush reconfiguration through a watch channel that holds one
policy per instance. The command completes when it publishes the policy, even during a long
publish or force flush. An idle emitter wakes on a change and re-arms its cadence for buffered
records. An emitter that was processing input reads the latest policy before buffering that input.
The publish already underway keeps its records, prepared payloads and retry state.

A materialized relay unit captures a row for release in its state task. The task serving the
release request encodes that row as an Arrow snapshot section, inline when it is small and behind
the node's data-path semaphore otherwise, and asks the state task to confirm it before
answering. The state task keeps applying input and handling requests while the encoding waits.

A statement that deletes state rows evaluates its condition on a task of its own. The unit's task
only finds the branches, and a branch's task only publishes its keys and removes the selected ones,
each between two of its events. [State Changes](#state-changes) describes the steps.

New owners serve the two planes from separate tasks. Each branch of a processor runs on a task of
its own, which takes the branch's batches from the processor's input relays itself. The unit's
supervisor loop answers every `ProcessorNodeCommand` and looks only after the batches no branch
reads: those whose branch is not here yet, is changing, or still waits for its state. A checkpoint,
a WASM reset's preparation and the unit's end begin once the loop has looked after every batch that
waited with the unit when they came, which orders them behind that input.

The heavy steps the unit's commands and its own schedule start run on tasks of their own beside
the loop:

- a checkpoint's visit of every branch;
- a WASM reset's preparation, which stops each branch the reset selects and builds its fresh guest;
- a claimant's release of a key, which stops the key's branch (a release at rest has a lane of its
  own, so it never holds back another step), and its forget of a key whose branch
  runs here again ([Partition transitions and key claims](#partition-transitions-and-key-claims));
- the save of the unit's lifecycle that installed claims and forgets wait for ([Settling an
  installed claim](#settling-an-installed-claim), [Confirming a forget](#confirming-a-forget));
- the unit's part of each branch the parametrizer partition created;
- the stops of the branches the parametrizer partition removed, or whose key it began anew.

When a step starts, the loop marks the branches it changes as changing, in the unit's own part of
each branch, and hands the step the running branches it stops. When the step ends, the
loop applies what it reports and answers the command that started it. A step that fails puts back
what it took: a reset's preparation that stops short restarts every branch it stopped, and a
release that fails leaves the key's branch where it was. While a step runs, the loop goes on:

- It answers the unit's reads, which arrive on a channel of their own. It names no branch a step is
  changing to an inspection, because that branch's task is stopping for the step.
- Every branch no step holds goes on reading its input. A batch for a branch a step is changing, or
  for a branch a WASM reset covers, stays in its relay and keeps its place there (see [What Waits
  For A WASM Reset](#what-waits-for-a-wasm-reset)), so it holds back only its own branch's senders.
  The loop goes on with its commands and with the batches of other keys, and looks at that batch
  again once the step or the reset has ended. A batch of a key's next lifetime can arrive while the
  unit still runs the branch of the earlier one. The loop then starts the stop of that branch as a
  step, and the batch waits for it in the same way. A new branch never begins inside a reset's scope
  while the reset runs.
- It starts a command's step whose branches no running step holds, so a claimant's release of a key
  runs beside a WASM reset of other branches. One step that changes single branches runs at a time,
  and so does one that needs the whole unit or a reset's scope. A command that needs what a running
  step holds waits for that step, and the loop takes no further command until that one has started.
  A claim's report and a retired transition install branches and let them read, so both wait for
  a running checkpoint, and a retired transition waits for a running reset too. The report on a key a
  reset covers waits [beside the loop](#what-waits-for-a-wasm-reset) as well.
- It takes its commands in the order they come, and any number of other units can ask it at once for a
  release, for a forget or [to take a key over](#records-of-one-key-in-two-partitions). Only one of
  them at a time, in the order they asked, waits for a place among the unit's commands, and only
  until the unit's channel holds its step. So at most two such steps that the unit has yet to take go
  before any other command.
- It wakes only for maintenance it can do now. A due wake comes before the loop's look at waiting batches, so a
  deadline whose work waits for a step would keep the unit from looking at any until that step
  ended. So an expiry scan that a step holds back sets no wake, and the step's end wakes the unit. A
  WASM reset keeps the branches it replaces in the unit's list, marked as changing, and the unit's
  lifecycle snapshots and offers go on beside it and name them like every other branch. The owner test
  `a_reset_held_past_the_lifecycle_snapshot_interval_leaves_its_unit_taking_sibling_input` holds a
  reset's preparation for several snapshot intervals while a sibling branch's batch arrives.

A checkpoint visits every branch, so it waits for every running step and runs alone, and the loop
looks at no waiting batch until it ends. One that a planned move asks for visits only branches that
move [still wants](#ownership-handoff-drain-before-freeze). The removal of branches holds that look
back until the branches it stops have stopped. Branches that read go on reading meanwhile. A stop,
a handoff or a drop, and the end of the domain's clock, wait for every running step and are handled
once they have ended, while the loop keeps answering reads: a step's branch is never cut short by
its unit's end. A drop shortens one wait. A branch that its partition removed can still have [a
result to send](#ownership-handoff-drain-before-freeze) and wait for its relay to take it, but a
drop waits for nothing the unit holds. So the unit's course says that it is dropped before the
command is sent, and the step that stops the branch then ends the branch's deliveries. The course
reaches the step also while the loop takes no command, because a batch waits for that step.

A unit follows its partition by comparing the view it last followed with the current one, which
visits only the branches that differ, so admitting many keys costs each of them once. The step
builds an empty part for every created branch and lets each read at once, while the loop goes on.
For a batch whose branch the step has not reached, the loop opens that branch itself. The step
leaves out a key whose earlier part has not ended yet, and the unit visits that key again once it
has. A branch the partition removes while its part is being built is in no entry of the view any
more, and the next step ends that part. A pass that met only creations starts no check of the parts
the unit holds, since that check visits all of them. A checkpoint, a reset and the unit's end wait
for the step, and it waits for them.

The loop runs three other heavy steps as attempts, each of which can wait for a CPU permit or
for room in a memory class:

- restoring the unit's branches, which reopens the retained state of the lifetimes they resume;
- building a claimed key's branch, which reopens the state the claim brought;
- building the branch of a key the unit has not seen, as an inferencer does while it reads its
  carried state.

An attempt runs alone while it makes progress, so commands keep their order behind work that moves.
Once it waits, the loop answers its commands beside it:

- While the restore waits, the loop can refuse a checkpoint and answer a state inspection. A
  handover that finds input waiting in the unit's relays waits for the restore to finish, and the
  restored branches run that input before the unit hands over. [Restoring Processor
  Branches](./shutdown.md#restoring-processor-branches) describes how the loop handles the other
  commands.
- A claimed key's build that waits goes on on a task of its own and reports the built branch back
  through the unit's commands. Meanwhile the loop goes on with everything else, further claims build
  beside it, and the key's input stays unread in the unit's relays until its branch may read
  ([Partition transitions and key claims](#partition-transitions-and-key-claims)). A WASM reset that
  covers the key ends the build and gives up its place in line, because the reset may wait for the
  same capacity. The build begins again once the reset let go of the key.
- A new key's build that waits goes on on a task of its own too, and the batch that needs the branch
  stays in its relay until the branch takes it. Meanwhile the branches that read go on reading. The
  loop answers the unit's reads, applies what running steps report and runs its lifecycle snapshots
  and claim retries beside the build, and leaves every other waiting batch until the build has
  ended. It takes one command meanwhile and handles it once the branch is there: a claimant that
  asked for the key would otherwise be told that the unit does not hold it. A stop or a handoff
  waits for the build as well. The drop that destroys the processor does not. It ends the build and
  releases the batch as done.

The save of the unit's lifecycle that an installed claim waits for ([Settling an installed
claim](#settling-an-installed-claim)) runs on a task of its own from its start, and the loop takes
its end as one more event. The unit's periodic lifecycle snapshot still runs in the loop, and so
does the save of its branch list that a [sync asks for](#saves-on-request).

A build that waits leaves the loop because of how the executor grants capacity. It hands a freed
place, or freed room, to the waiter first in line, and only that waiter's own progress uses it. So a
build the loop stopped driving, while it handled a command that itself waits for capacity, could
hold what that command waits for.

A WASM reset's rebuilds, its abort's restore of the branches it stopped and its commit's start of
the fresh branches build branches whose guest their branch task instantiates later, so they wait for
nothing in the loop and run there.

Each branch reads its own part of every input relay on its own task, so a full or busy branch holds
back only its own senders and never stops the unit's loop from answering commands or looking after
other branches.

A processor branch's task answers its commands beside the event it runs: a batch, a tick, a retry of
messages parked on materialized state, a force flush, or a checkpoint's own work. It takes its
processor out for the event, drives the event as a future and takes its commands while the event
waits, as the unit's loop does beside an attempt; the event runs alone while it makes progress.

- An inspection of a reorderer or a correlator is answered at once, from the ready copy of what the
  branch held as the event began ([State Inspection](./state-inspection.md#concurrency)). It never
  waits for the event's wait for a worker or for memory, and never sees part of the event.
- A checkpoint that publishes nothing from the live state is answered at once: a junction's, and the
  backup cut of a reorderer or a correlator, whose held rows a backup leaves out, of an inferencer,
  whose carried state the branch published with the last batch that advanced it, and of a WASM
  guest, whose state the branch saved at the end of its last callback. A deduplicator's and a
  window's checkpoint, and a handoff's checkpoint of an inferencer or a WASM guest, publish the live
  state, which holds part of an event while one runs, so they wait for the event's end. A handoff's
  checkpoint of a reorderer or a correlator publishes that the branch holds nothing, because the
  move cuts what it holds, and waits for the event's end too. A backup cut and a handoff send them
  only after their drain has waited for the batch in hand, so they wait at most for a tick, a flush
  or a retry the branch began before. A checkpoint's own work, a WASM guest's save included, then
  runs as an event of its own, beside further commands.
- A planned stop, a handoff, an eviction or a detach, waits for the event in hand, as backpressure,
  while the branch keeps answering inspections. An eviction also ends the branch's deliveries as the
  branch takes it, so an event that waits at a relay ends soon. Only a branch that can still owe a
  result finishes its deliveries first. The drop that destroys the processor waits for
  nothing: the branch throws the event away where it waits, releases as done everything its
  processor still holds and the input still queued for it, and the messages of the event it threw
  away are refused, as the drop statements of the [Plexus Overview](./plexus-overview.md) say. A
  retry of parked messages takes a message out of the processor's queue only once the state it
  waits for was read, so a drop that arrives during the read, which can wait for another node,
  finds the message among what the processor still holds.
- A deduplicator's, a window's, an inferencer's or a reorderer's snapshot task asks for a
  publication of the whole state of the branch, so the branch takes that request between two events.
- A branch follows its unit's course, one value the unit's handle publishes for all of its branches:
  [what becomes of the unit and of the state it keeps](#ownership-handoff-drain-before-freeze). The
  branch keeps the value beside its own state, so no batch reads the shared one, and reads the
  shared one again right before it runs a due timer or a flush. A branch whose unit does not run on
  also waits for the next change between two events, as for a command, because the results it leaves
  can become its own again. A reorderer's branch always waits for one, because it learns this way
  that the key its rows were admitted under ends. The unit publishes that when a change replaces the
  key, before it hands the unit over or, for a domain pause, before the node's part of the pause
  drains, and takes it back when the domain runs on without the change. As the key ends the branch
  releases the rows it holds, in that key's order, as an event of its own beside its commands, and
  it releases each later batch right after taking it, while the batch still counts as work in
  motion. The last flush of a stop reads the shared value too, so a branch that takes the stop
  before it sees the end still releases its rows.

The branch keeps at most three commands for the end of its event: a checkpoint, a stop and the end
of its command channel. The unit asks a branch for one checkpoint at a time and waits for its
answer, and stops a branch once, so the bound is never exceeded; a full queue would only leave
further commands in the channel until the event ends. Beside them it keeps one change of its state,
which it applies after the commands. One statement at a time works on a unit and waits for the change
it handed over or withdraws it, so a second change only ever replaces a withdrawn one. A branch that
stops lets the change go, and the statement learns at once that nothing was changed.

A reingestor's task answers its drop apart from the batch it runs. The batch waits for a data
worker, a data-path permit or memory while its input predicates and its routes' programs run, for
room in a route's entry point, for an error relay while one of its routes' error arms runs, and for
required materialized state, and every one of those waits ends at the drop. A step that waits resolves none
of the batch's acknowledgement shares before it ends, and a hand-over to an entry point reserves its
place before it sends the batch, so the drop finds exactly what the batch still holds and releases
it as done. The report counts each input message once if the drop releases any of its copies. This
includes a message one route has handed on while another still holds its copy. With several routes,
each route keeps the input positions until it hands the batch on and accounts for them in the node's
held memory. A drop that comes while the task still waits for its domain's routing releases what the
task's relay delivered to it. A stop and a force flush still wait for the batch in hand, which they
order behind in the data stream.

An emitter's task answers its drop apart from the work it runs, and every wait of its loop ends at
the drop. While the task waits for input, publishes, retries, commits or reopens its client, its
buffer and its connector hold every record, and the drop releases them there: the buffer takes a
batch before the batch's publish begins. A reopen ends at the work cancellation the drop raises, and
the loop ends with it, so a reopen the drop ended counts no failed reconnect and publishes no retry.
Other rows are in hand, outside both: those of a batch that waits for required materialized state,
or for a data worker, a data-path permit or memory while the emitter's source filter, ordering
group, route or envelope runs, and those an error arm has not answered yet, the rows of a failed or
given-up publish included. The step that waits answers none of the rows it holds before its wait
ends, so it releases exactly those as done, and the report counts each record once. A stop still
waits for the batch in hand, and terminal teardown still races the whole task, as
[Emitter payload assembly](#emitter-payload-assembly) describes.

A parametrized entry point, the supervisor of an ingestor's or a reingestor's keyed route, answers
its commands apart from its data work. It hands each accepted batch to its branch on a dispatch task
of its own, so a hand-over waiting for room in a full relay waits beside the supervisor, and the
supervisor keeps answering the checkpoints of its branch record, which a planned move's capture
and a quiesced backup ask for. A new key's branch build waits for nothing there: the entry point's
branch has no processors, and a relay part opens its materialized state on the dispatch task at
its first batch. So the supervisor builds inline, and holds no heavy work of its own.

While a batch in its hand waits, the supervisor takes nothing further, whatever the branch of the
next batch. A batch waits for its place in its branch's part of the relay, at a closed gate, for its
turn on the branch's channel to the relay's owner on another node, or behind the dispatch of its
branch that is in hand. The supervisor's input and the route's input hold one batch each, so the
wait reaches the source, and no buffer grows behind a slow key. A dispatch announces that its batch
departed as soon as the relay holds the batch here, or the batch is on its way to the relay's owner
on another node. From then on the supervisor takes the next one. The batches of a relay whose owner
is this node therefore enter it in the order their source gave them, across branches too. Batches of
different branches travel to an owner on another node at the same time, one of each branch. The
departure is the dispatch's own signal: the supervisor waits for it beside its commands, and a
dispatch that ends without one, such as a refused batch, ends the wait as well.

A branch whose lifetime its partition ends while a dispatch delivers it keeps that dispatch and the
batch that waits behind it. The partition ends a lifetime as its limit retires the least recently
used branch, as its TTL expires it, or as it creates the key anew. Every partition service of a
parametrizer on a node announces branch removals and drains, whole-table replacements, and
partition-service replacements through one shared parametrizer-wide change feed
(`ParametrizerBranchChanges`). Each entry-point route subscribes to that feed before restoring its
handed-over branch snapshot, so no removal or partition replacement between restore and the route
loop is lost. Normal removals arrive incrementally from a bounded recent-removal ring so each
decision checks only the affected branch key in O(1) rather than scanning every retained branch;
partition-service replacements, whole-table installs, and ring overflows coalesce into one linear
reconciliation pass. The supervisor ends the branch once no dispatch holds it: when the branch's
last dispatch completes with nothing waiting behind it, or when the batch that waits takes its turn,
and that batch and later ones go to the key's new lifetime, placed again if the table no longer
holds the key. A batch of the key's new lifetime that arrives meanwhile waits behind the dispatch in
hand, so the key keeps its order. Ending the branch while a dispatch holds it would refuse the batch
in hand and the one behind it, and an acknowledging source would send each of their whole batches
again, to every path that had already taken them. Whether a dispatch holds a branch is the
supervisor's own state: the branches whose dispatch is in hand, which it changes only between its
own steps. While the dispatch waits for room, the relay holds the retired branch's batches as it
holds every removed branch's, and the parametrizer's count does not include the branch (see
[Relay branch parts](#relay-branch-parts)).

A checkpoint is answered once every hand-over the entry point accepted before the request has been
handed on, the dispatches in hand and the batch that waits behind one alike. A hand-over accepted
after the request does not delay the answer, so input that arrives behind a full relay never holds a
checkpoint back. The wait for the earlier ones is the contract both callers rely on: they stop the
entry point's input before they ask, and they treat the answer as the point where everything it
accepted has been handed on. Every hand-over carries its node's count of the batch: the route counts
a batch while it buffers it, the hand-over takes up that count before the route lowers its own, and
the dispatch releases it once the root relay holds the batch. A drain therefore sees a hand-over,
acknowledged or not (`MODE NO ACK` input, an endpoint request that waits for no reply), while it
waits in the supervisor's channel or behind its branch's dispatch in hand, and never reads the node
as holding nothing in between. For a planned move the checkpoint's wait also keeps the move from
capturing, and the successor from starting, while the old owner still holds an accepted batch, so a
key's batches never reach its relay out of order. A planned move therefore still waits behind a slow
consumer, as backpressure, until a batch waiting for room in a relay can be carried with the move.

The supervisor holds one checkpoint request at a time. It marks the request's place in the order of
admissions, counts the hand-overs admitted before it, and answers once each of them has left: its
dispatch completed, or the route refused it. The count is the supervisor's own; no other task reads
it.

### What Waits For A WASM Reset

A [coordinated WASM reset](./wasm-state.md#coordinated-reset) reaches a processor's unit in several
commands, and its gate holds back only new input. What the relays accepted before can reach the
unit between any two of those commands, and so can the report of a claim. The loop keeps both in its
`ResetBacklog` (`src/runtime/processor_branch_task/reset_backlog.rs`), beside the one event it can
let wait, so it goes on with sibling branches and answers its commands meanwhile. [Input During A
Reset](./wasm-state.md#input-during-a-reset) says what a user sees of this.

- **What a reset covers.** At the top of each turn the loop reads three scopes: the one a running
  preparation replaces, the one that is prepared and not committed yet, and the one behind the
  reset's fence. Whatever changes one of them ends the loop's turn, so a turn judges everything by
  one reading.
- **Input.** Input of a covered key waits from the start of the preparation until the reset is ready.
  What a settled claim releases was accepted before anything of its key that waits here, so it goes
  ahead of that. When the reset lets go, the loop runs what waited, one batch after another, before it
  takes more from its relays. Input that a command drains from the relays meanwhile lines up behind
  it, and what another reset covers by then waits again, in its old order. No command waits for this
  input, as none waits for the batches the relays hold.
- **Its bound.** Once the fence is up, the unit holds as many batches as the relays behind the reset's
  gate may buffer for it, and leaves everything further in its relays. While the reset is still
  preparing, one batch that waits is enough for that.
- **The gate.** Only the reset's gate tells the unit whether anybody goes on with the reset. The loop
  looks for that gate on its node when the fence goes up, keeps it, and waits for its end beside its
  other events. When the gate opens, the loop looks once more, since the same request may have closed
  another one. If there is none, the reset has stopped on the way: the leader of a reset that becomes
  ready opens the gate only after the unit has ended the reset. The loop then refuses the scope's
  input: what waits here, what is parked for a claim, and what still arrives, until the same request
  reaches the unit again. Kept here, that input would hold up the relays whose gate the request has to
  close first.
- **Claims.** The report of a claim on a covered key waits from the start of the preparation until the
  unit commits or aborts the reset, and the loop takes it before any input. [Claims During A WASM
  Reset](#claims-during-a-wasm-reset) describes what becomes of it.
- **The unit's end.** A stop and a handoff first run the input a reset let go of. Input that still
  waits then is refused, since the guest that would take it starts elsewhere. A drop releases both as
  done. A schedule swap that ends the unit [first waits until it holds
  nothing](#the-holds-of-a-schedule-swap), and its node applies the reset's next phase only after the
  swap. So once a swap has told the unit that it ends, the loop treats the reset like one that has
  stopped, and refuses that input at once.

### Activity reports of processor input

A batch of a parametrized processor runs only once the parametrizer partition's owner has recorded
the batch's activity against its branch's incarnation, which keeps the branch from expiring or being
evicted while its input runs. An owner that removed or replaced the branch refuses the report, and
the batch is refused rather than run, so its source sends it again.

When the owner runs on another node, the unit's loop sends the report of a batch for a branch it
already runs as it hands the batch over, on a task of its own, and waits for nothing. The branch's
task holds the batch until the owner answers and takes no further input meanwhile, so its batches
run in the order the loop handed them over. Its ticks, flushes, retries and commands go on as they
did while the loop held the batch for its report. The batches of several branches thus wait for
their owner at once, and a slow link to the owner costs each branch one round trip per batch, rather
than costing the whole unit one round trip for every batch of any branch. A report that meets an
owner [resting for a planned move](#moving-a-parametrizer-partition) waits for the move on its own
task, and asks again once something it watches of the move changed, while the branch holds the
batch.

A batch whose branch the loop builds or replaces waits for the owner's answer in the loop, so the
loop builds a branch only for an incarnation the owner still holds. So does every batch whose owner
runs on this node, whose report is answered without the interconnect. A unit that was told to hand over, or to end with its processor, asks once more after a
refusal, waits for no move, and when the owner then rests for a move, was replaced or has left, the
batch runs in its branch all the same: this node may install the partition's next owner only once
the unit has ended, or not at all. The branch's idle time then runs from the activity its owner
recorded last. A report the loop makes and one on a task of its own end alike. A branch that stops
for a handoff, an eviction or a WASM reset runs the batch it holds once the owner recorded its
report, or once the unit's end settled it. A branch that ends with
its unit runs it at once: a unit's end asks the owner nothing, since a domain's teardown takes the
owner's execution off the node first. A drop releases that batch as done and ends its report. The
owner tests in `processor_branch_task_tests::owed_activity_reports` hold a report while the branch
answers its commands and keeps its next batch waiting, refuse a batch whose branch the owner
replaced, evict a branch that holds a batch, stop one for a reset, end one with its unit and drop
one.

## Mutable Execution State

Per-row mutation is kept close to the lane that orders it. A global concurrent map is an index into
those lanes, not the owner of their inner state. Once a task has found its lane, later mutation does
not repeatedly acquire the registry guard.

### Ownership handoff drain before freeze

The runtime closes intake and the affected boundary gates, then requests a force flush and
confirms the admission hold. Each participant registers with the affected owners and reads the
work counts. When those owners see work leave, or arrive where a flush releases it, they wake the
participant to read again and flush what remains. The participant sends updated counts for timeout
diagnostics.

When a batch can arrive from another cluster node, the coordinator asks for the drain in two steps, so
that no participant freezes while another one can still hand a batch on to it. A participant that
answers the first step has handed on what it held and freezes nothing. The second step is asked once
every participant answered the first. The reading that then finds the local scope drained publishes
the ownership freeze. Capture requires both the held operation and its own coordination identity's
freeze. The observation retains the operation's registry guard through publication, so release cannot
withdraw its hold between observing drain and publishing capture readiness.

A capture has the branches of a processor's unit hand over one after another, and its move can be
given up meanwhile, for example because another participant's capture failed. The branches that have
not had their turn then hand nothing over and keep what they hold, and a capture that is still
waiting for another step of the unit is refused. The branch whose turn it is finishes first, and
until it has, the unit stays frozen. Otherwise a reorderer's branch could still publish its copy
without rows after the unit went on, over a save that counts those rows as kept. The publication of
the freeze therefore counts the hand-overs that run beside the moves that hold the unit, and
whichever ends last wakes everyone who waits for the unit.

A move's reading covers every relay its units read, also one the hold leaves open because its rows
stay inside this node. It reads the counts in the order a batch passes them: what each relay holds
in transit, what is queued for each moved unit, the reads a moved ingestor began before the hold and
has [yet to finish](#when-an-ingestor-has-stopped-admitting), then the work each unit has in hand.
Each owner counts a batch before the one behind it lets go, so a batch that moves on during the
reading shows up further down. A batch can also leave a unit for the next relay behind the reading's
back. The admission sequences of those relays, read before and after everything else, show that one,
and it counts as a relay batch still moving. The task that reads a unit's relays registers its
queues with the unit's work counters, so the reading counts that unit's own backlog and never the
one another reader of the same relay has.

What a graph node's error arms buffer until their route flushes counts as the graph node's work, from
before the failed row lets go until the error relay accepted the record. While a drain waits for that
work, the task that buffers the records sends each one on as it comes, because the flush the drain
asked for may have run before. The task serves every unit of the graph node on this node, so the drain
of one partition reads that count too, after the partition's own.

A timer of a processor's branch can release rows while no input arrives. The branch counts a due
timer as work before it looks at the freeze again. The drain publishes the freeze, updates the same
count by a read-modify-write that changes nothing, and then reads everything once more. So either the
timer's work shows in that second reading, or the branch sees the freeze and leaves the timer to the
unit's next owner. `loom_counted_work_shows_in_a_drains_reading_or_sees_what_the_drain_published`
exercises the two updates of the count over the production counter. The freeze itself is published
through an `ArcSwap`, which no model opens. A second reading that finds work lifts the freeze again
before the drain goes on, because the rows a timer releases can be meant for another unit that froze
with it.

The local affected scope of a planned move includes the relays its units read that the hold leaves
open, because everything that writes into them moves too and their rows never leave one cluster
node, so the work on them drains; the drain registers for those relays' changes too. A reading reads
the admission sequences of the relays it drains before and after its counts, so a batch that moved
between two counts while they were read shows as a relay that admitted one, and the reading is not
drained. A batch can still reach a unit after its node handed on everything it held, as one another
node was handing on does, so when the rows of a move can pass between cluster nodes the move asks
every node to hand on its whole share before it asks any to settle, and only the reading that finds
a node settled freezes the units it moves. Once every node handed on, no fenced relay holds a batch
anywhere and none can accept another one, so a settled node waits for no batch that another node
still holds.

A timer can also fall due once the unit is frozen, while it waits for its end. By then the move has
copied the unit's state, and the unit's next owner goes on from the copy. If both sent the result,
it would arrive twice. A domain that is rebuilt in place has the opposite problem: its relays end
together with its units, so a result that a unit sends as it ends can find no relay any more. One
rule covers both: whoever goes on from what a unit saved sends what falls due in it. A unit that
ends sends only what nobody after it can.

A branch cannot tell which change ends it. Whoever ends or pauses a unit therefore publishes what
becomes of it, the unit's *course*, to every branch of the unit, whether a restore, a first batch, a
claimed key or a reset of its guest's state started the branch. A branch reads the course whenever
it looks at its timers, and again for its last flush:

| What becomes of the unit | Who publishes it | A result due in a window | A due timeout of a WASM guest | A due row of a reorderer or correlator |
| --- | --- | --- | --- | --- |
| It runs on | A unit's start in a running domain, and every pass that applies a state in which the domain runs | Sent | Run | Sent |
| Another task replaces it on this node, while the relays run on | An entity swap in place, as it ends the unit | Left to the replacement | Run | Sent by the unit that ends |
| A task on another node goes on from the copy | The swap or the rebuild that ends a moved unit. A swap that [waits for the unit](#the-holds-of-a-schedule-swap) publishes it before the wait | Left to the next owner, which sends it as it starts | Not run. The next owner's guest asks for its timeout again with its next input | Sent by the unit that ends, because a move copies none of these rows |
| It rests until its domain runs on | [The drain of a paused domain](#a-paused-domain-at-rest), a unit's start in a paused domain, and the end of an execution that nothing replaces at once | Left to whoever goes on from the state once the domain runs on, the same unit or the one that follows it | Run only while the guest holds input that a source still waits for | Sent |
| Nobody goes on from its state | A change whose next graph has no such unit or keeps its state under another identity | Sent | Run | A reorderer releases every row it holds, in the order of the key that admitted them |
| A `DROP` of the processor destroys it | The drop, before it ends the unit | Discarded with everything else the unit holds | Discarded | Discarded |

When a planned move takes a reorderer or a correlator together with a relay it writes into (its
normal output, its correlation-timeout relay, an error-arm relay, or a relay whose downstream
reader moves with it), the move's own `OwnershipHandoff` hold still keeps that relay's `Producers`
gate closed while the former server ends the processor, and the relay's former owner may already
have applied the new schedule and stopped owning the relay. Before stopping any source or engaging
stage holds, the swap therefore arms planned-move deferred handoff on every relay unit held closed
by the matching `OwnershipHandoff` hold that a stopping part (or a staying node downstream of one)
can write into (`Runtime::begin_swap_handoffs`). When the stopping processor or error arm flushes
due rows, the relay's producer path hands them straight to `DeferredOwnerDeliveries` before the
relay's `Producers` gate (with attached acknowledgement shares, `RelayDeferredAdmission` transit
accounting, and held-memory tracking) and returns immediately so the swap finishes and announces
`RuntimePrepared`. Once the swap publishes the new revision's routes (advancing `route_generation`)
and the coordinated `OwnershipHandoff` hold ends across all participants (`PlannedHoldRelease`),
the drainer delivers the held rows in per-branch FIFO order onto the newly published owner (local
or remote) using `OwnerEntry::Accepted`, while post-swap producer batches wait outside the gates
until earlier deferred rows for the same branch drain. If the swap fails and rolls back,
`route_generation` does not advance, so deferred rows remain safely held without refusal or
delivery onto stale routes until the retry swap publishes and the hold releases.

A guest whose state goes to another node gets a last `nervix_flush` only if it ran since the
previous one. Its saved state never holds input or output it buffers, so what such a flush sends is
in no copy. The drain of the move had it flushed after its last input, so normally nothing is left.
Without such a drain, as after a failover from a node that was only [out of
reach](./shutdown.md#when-the-former-owner-is-gone), the guest can still hold input. A timeout that
ran after the last flush can leave output as well. In every course the buffers of routes and error
arms keep their own timers.

A move that is called off changes no course. Its unit thaws and sends what fell due meanwhile. A swap
that fails puts each unit that runs on back on the course it had, and what fell due leaves in the
same way.

One branch can also end while its unit goes on: its parametrizer partition removes it once its TTL
passed or the parametrizer is over its limit. Nobody goes on from that branch's state, so by the same
rule the branch itself sends a result it left there, before it ends. It can have left one if its unit
was on a course that leaves results, or if the branch has only just started, from the state of
another that did. Like every planned step it then waits for room in the relay. A branch that has
nothing left to send ends at once, and with it a delivery that still waits for a relay. Three kinds of
branches send nothing as they end:

- A branch of a frozen unit, or of one that was handed over. The copy holds the result, and the
  branch that starts from the copy sends it. This also applies when a frozen holding unit releases
  a key to another partition's claimant: the release stops the branch under `UnitCourse::HandedOver`
  so the frozen holder neither fires a due timer nor overwrites an unfetched capture revision, and
  if the move is called off the released key stays quiet on thaw while unclaimed keys send what fell
  due.
- A copy that the unit of another partition went on from after [a key moved
  there](#partition-transitions-and-key-claims), including a restored misplaced branch on a moved
  holding unit that rests under `UnitCourse::HandedOver` until its claimant confirms the key is
  absent.
- A branch that came back from a running copy after a crash and that its partition's list no longer
  names. Its earlier task can have sent the result already.

One commit can move a unit and alter it as well. A unit's saved state is found by its identity, so
if the change gives the state another identity, the next owner finds nothing in the copy. The swap
and the rebuild compare both identities before they end the old unit. If they differ, nobody goes on
from the state, and the old unit sends what is due.

The course reaches the branches through a watch channel. A branch counts what it is about to do
before it reads the course, and a node that looks for work in motion publishes the course before it
reads that count. The channel's lock orders the two, so either the branch acts on the new course, or
the node finds its work. No check makes a memory-ordering claim about the channel, and it is no
tracked lock, so the deadlock detector has no evidence for this protocol.

`shuttle_a_result_due_during_the_move_of_its_unit_leaves_once` and six more checks race a window's
deadline with each of these changes over the production branch loop. [Protocols And
Their Checks](#protocols-and-their-checks) lists them.

A unit that moves can also be asked to forget keys that other partitions took over, and it still
takes that request while it is frozen. It counts the forget as its work as it does a due timer, and
refuses it once it is frozen, as [Confirming a forget](#confirming-a-forget) explains.

Such a unit can be taking keys over from other partitions as well. The drain waits for a claim that
input waits for, because that input counts as the unit's work, and for a claim that the key's holder
offered. It does not wait for a claim that nothing in the unit waits for, which may still be asking
another cluster node. Once a relay's unit takes such a row in, that counts as its work in the same
way. A frozen unit takes no key in, as [A planned move of a claimant takes no key
in](#a-planned-move-of-a-claimant-takes-no-key-in) explains.

A record can also wait in one unit until the unit of another partition has [taken its key
over](#records-of-one-key-in-two-partitions). It counts as the work of the unit it waits in. If a
move froze the other unit first, that work would never end, and the drain would wait until its
deadline. So the hold of a move that takes both units along first closes and empties the relays that
lead records to them, on every cluster node. Only then does it freeze one of the two. By then no
such record is on its way any more, and those that wait still find the other unit running. [Planned
Ownership Handoffs And Failover](control-plane.md#planned-ownership-handoffs-and-failover) describes
the phases.

A hold closes and observes only the relays it names, so a held graph node can still take a batch in
from another relay after it flushed, as when the node in front of it moves too and the relay between
them runs on another cluster node. Work therefore arrives at two moments: as it enters a route's
flush buffer or what a processor collects or buffers for its routes, and as a batch a graph node
took in from a relay leaves the node's hands. The second moment covers what nothing else announces:
a batch a reingestor or an emitter collects, the messages an emitter counts apart, and a row a WASM
guest keeps, which only the drain of a planned move counts. The update that counts the batch as gone
also tells whether a drain observes the node, so without one the arrival costs nothing more.

A WASM guest can keep a row until it is asked to flush, and the copy that a move takes never holds
one. So the drain of a planned move also counts every branch whose guest took input in since its
last `nervix_flush`. The flush that engaging the hold asks for isn't enough. The node of the guest
engages before the owner of the relay in front of it does, and a batch that crosses in between
reaches a guest that has answered already. When a reading finds such a guest and its unit owes no
flush, the drain asks that unit for another one. It asks the unit alone, so an emitter that still
owes the domain's last flush keeps no guest from it. This comes to an end, because nothing reaches
the unit any more once every relay it reads is closed and empty. A guest that only ran for a timeout
doesn't hold the drain: in a processor with many branches there can always be another one that did.

Relay consumers reuse the notification that wakes publishers when a queue frees room. The relay
transit, quiesce and acknowledgement counts hold the observer bit in their existing atomic word.
The same update that counts released work sees that bit, so without an observer it performs no
extra atomic operation or notification. Only registration and cancellation acquire the observer
lock. Before each snapshot, the drain registers for changes and uses an acquiring read-modify-write
on each observed word. Work released before that step is visible in the snapshot. Work released
after it can wake the registered drain. Force-flush completion also wakes the observer, and a new
generation requires evidence that work moved since the last flush. This lets a pending connector
retry finish on its own wake.

The force-flush and quiesce checks cover completion visibility. Freeze checks cover publication
and wakeup order. `shuttle_a_held_gate_flushes_every_batch_handed_to_a_route_around_its_flush` covers
a batch an ingestor hands its route around the route's flush, which moves between two counts of one
unit and changes neither total.
`shuttle_a_held_gate_flushes_every_record_its_graph_node_takes_in_around_its_flush` covers records a
graph node takes in from a relay around its flush and keeps where no count shows them.
`shuttle_a_planned_move_drains_a_row_its_guest_keeps_after_a_flush` covers a row that a moving guest
takes in around its flush, and
`shuttle_a_planned_move_ends_its_drain_with_the_branch_whose_guest_it_waits_for` a branch that ends
while the drain waits for its guest.
`loom_an_ownership_handoff_drain_sees_a_row_on_its_way_through_a_guest` exercises the counts that
such a row passes: its unit's work, its guest, and its unit's work again.
The ownership drain reads force-flush obligations before admitted-work counts. Acquiring a
completed flush therefore makes a parked message that the flush resumed visible to that drain.
`loom_an_ownership_handoff_drain_sees_work_resumed_before_flush_completion` exercises the production
counter method; its qualification weakens that method's existing acquire. The handoff publication
check races the production freeze decision against the actual participant's flush completion.
The public shutdown regression holds an admitted Kafka route until handoff publishes its flush
request, then verifies completed drain and exactly one acknowledged output. The diagnostic lane
registers that path in the active, order and lifecycle-stress selections; async wakeups, transport
and deadlines remain outside
tracked blocking-lock detection.

### Topology publication and its retry

The leader's watcher of an inherited parametrizer, or of an ingestor whose instances follow a
topic's partitions, publishes a topology in one try. A try goes through these steps:

1. It plans the new schedule. When the planner refuses it, or a cluster node that hands state over
   or takes it over is not available, the try fails here and no ingestor was paused.
2. It takes its turn. While the publication of another watcher hands over a graph node that this one
   would hand over too, no try is made: the pass waits until the other one ended and plans again.
3. It closes the entity gates of every graph node the change replaces, on every available cluster
   node, and waits until they drained. Closing and draining share one entity gate deadline.
4. It hands over the units the new layout regroups: they drain, the nodes that own them capture
   their state, and the nodes that take them over prepare it. The whole handoff has an entity gate
   deadline of its own.
5. It commits the topology, provided that everything the plan read still holds.
6. It applies the new schedule, activates the prepared units and releases the gates.

A try that fails in steps 3 to 5 aborts its handoff and releases its gates, and the ingestors go on
under the previous layout. Every step after the commit only applies what was committed.

The turns matter to an ingestor that feeds several inherited parametrizers. Each of them has a
watcher, and a grown topic gives all of these watchers the same units to hand over. A cluster node
refuses to prepare a unit that another handoff holds, so two tries made at once could each win one
unit and lose another, and both would fail on a healthy cluster. A turn ends with its try, however
that ended. Publications that hand over no common graph node go on beside each other.

One failed try leaves one of three things behind, and the watcher keeps it until a topology is
published, until none is left to publish, or until a changed input starts afresh:

- *An input changed under the try.* The next pass makes another first try. A change that decides
  starts that pass at once. A commit can also overtake a try and decide nothing, and then the next
  poll of the topics starts the pass.
- *The inputs refuse the try* (step 1). Only a changed input starts one.
- *The try failed behind its gates.* A rehearsal task runs. When it ends, one more try follows. When
  that one fails behind its gates too, only a changed input starts another.

The inputs are the observed topology, the leader's tenure, the committed records the plan reads and
the member runs placement counts on. The watcher compares them by value, because an announcement can
concern another domain. It compares only what can decide a try: what a graph node executes and not
its labels, where a unit runs and not which generation of a WASM guest's state it holds, and no
resource of the domain. An edit of the rest would otherwise start a try that fails like the one
before it. The watcher marks every announcement seen before it reads the inputs, so a change that
lands under a pass, or between a reading and the wait after it, ends that wait. The poll of the
topics goes on beside all this. A pass it starts makes a try only if one of these events allowed it.

The rehearsal runs in rounds. The leader waits until it can commit, asks every node to finish what
the change's graph nodes hold there, and then has the nodes do the disk work of the handoff in the
order of the handoff: what follows one another there follows one another here. It measures the two
parts against the deadline as it stands when the round begins, and the rehearsal ends with the first
round whose parts both fitted while the leader could commit. No timer ends a round. A round that is
too slow ends when the slow part does, and the next one begins at once. The rehearsal is a task the
watcher owns. A first try on new inputs withdraws it and does not wait for its end, and a watcher
that ends waits until its rehearsal ended.

On slow storage a handoff takes as long as the reads and the writes that follow one another,
whatever their size, so a rehearsal goes through as many of them in a row:

- *The state of the old units is divided.* Every new unit gets its share of one old unit after
  another, and has one checkpoint of it on stable storage before it turns to the next. The new units
  do so beside each other and do not wait for each other. The leader asks another node for each of
  these captures with a request of its own, and the replication connection to a node has room for
  six at a time. With many units the captures queue there, so a rehearsal has no more copies under
  way on another node either.
- *The nodes take the new units over.* A unit goes to its owner first and then to one replica after
  another, and each node prepares one unit at a time. It reads the unit's shares of all old units:
  its own ones side by side, and those of another node one checkpoint after another, because the
  bulk connection to a node has one stream for saved state. It then writes the checkpoints it merged
  from them one after another, and at last its record of the unit.

Every write waits for stable storage, that of empty state included. A reorderer's branches hand over
that they hold no rows, so a rehearsal writes that for each of them and does not copy the rows they
saved. Only one try follows the round that fits, so a round should not be shorter than the handoff.
The processor's work is what it leaves out: nothing is merged in a rehearsal, the reads take a
share's average size, and a small write stands in for each merged checkpoint.

What a rehearsal cannot show is work that ends only while records keep coming. A correlator's record
leaves when its partner arrives or its `MAX TIME` is over, and a flush moves neither it nor what a
WASM guest keeps back from one. Where the change keeps the partition count, its drain also waits for
the rows that `REQUIRED WAIT` parked. Behind closed gates no newer record comes. When such work does
not end within the deadline, both tries fail and the topology waits for a changed input.

`shuttle_a_changed_input_allows_the_next_try_whenever_it_arrives` and
`shuttle_a_fitting_rehearsal_allows_one_more_try_and_other_announcements_none` explore the
production loop with a watcher whose poll never comes due, so an event the loop missed leaves it
waiting and fails the check.
`shuttle_publications_of_a_common_graph_node_take_turns_and_each_gets_one` explores the turns of
three publications, one of which ends beside the wait of the others. The waits are asynchronous and
stay outside tracked blocking-lock detection.

### Domain drain questions

A node holds a question about a whole domain the same way: the drain of a paused domain, a step of
a backup cut's drain, a drop's report, or a step of a stop's drain. It registers with every owner of
the domain's work on the node and only then reads the domain, and reads again when an owner
announces that work left. The owners are the node's quiesce counts, the domain's acknowledgement
roots, its relays' transit and consumer releases, its generator activity, what its emitters hold and
the publishes they wait to see confirmed, its ingestors' quiesce publications and the reads they
have underway, its emitters' retry status and its force-flush completions. Generator activity, reads
underway, emitter holds and confirmation waits are counts with the same observer bit, so a
generator, read, emitter or confirmation that ends without an observer performs no extra atomic
operation or notification. An emitter's buffers each add to and withdraw from the unit's held count
only their own share, and a buffer that ends withdraws its share as it is dropped. An emitter's
retry status announces a retry that begins, as a failure with a retry replaces one without, and one
that ends, as its failure clears or a failure without a retry replaces it, never a healthy publish:
a stop tells what a retry holds from work in motion, so the records an emitter hands to its retry
schedule turn into held work without any count falling. A newly applied revision, or an emitter task
that registers or retires its counts, makes the question register afresh, because an emitter task
registers its counts once it runs, which can follow the revision that started it.

The questions differ in the acknowledgement roots they wait for. A paused domain's drain waits for
every root, and as the domain [rests](#a-paused-domain-at-rest) it also reads whether a share is
parked on `REQUIRED WAIT`. A backup cut's drain waits for every root apart from those whose pending
shares are all parked that way. A stop's steps and a node's save wait only for the roots that
resolved and whose owner has yet to confirm the outcome, the [acknowledgements on their
way](#acknowledgements-on-their-way). What an unresolved root waits for shows with whatever holds
it, in motion or held, so a stop neither counts it twice nor waits for held work through it.

While the node holds any work of the domain, the question requests a force-flush generation unless
one is running, and another only once work moved since the previous one: a count of work fell, a
relay took or handed on a batch, or work arrived where a flush releases it (a route's flush buffer,
what a processor collects or buffers for its routes, an emitter's buffer, or wherever else a graph
node keeps a batch it took in from a relay), which also wakes the
question. The last counts although the node's work stays where it was: a batch an ingestor hands
its route moves between two counts of the same node through no relay, and a batch a relay hands a
processor or an emitter that already ran the generation waits in its buffer for the next one. Such
an arrival counts, and wakes anything, only while a drain observes the count it changes, which its
update reads in the same word, so with no drain registered it costs the hot path nothing beyond the
update; work that arrived before the question registered is in the work its first reading holds, or in
place for its first flush, and
a question that registers afresh compares no motion with an earlier flush. A flush's own work in
hand neither wakes the question nor counts, so a generation that moved nothing earns no other. A
paused domain's drain,
the first step of a cut's drain and the release step of a stop's drain stand: the node announces
each new reading until the coordinator withdraws the question, and keeps releasing the work that
reaches it after its own part drained, because another node's flush can still send it some. A
stop's release step releases nothing until the node applied the stop, and the application of the
stopping record's revision makes it begin. The other questions answer once they
reach their state. A paused domain's question and a drop's report first wait for the node to apply
the runtime revision they name, so neither is answered from a state older than the pause or the
drop.

One question names graph nodes instead of the whole domain: deliver what they hold, for a hold on
another node that waits until an ingestor's records are finished ([Planned Ownership Handoffs And
Failover](control-plane.md#planned-ownership-handoffs-and-failover)). It registers with the counts of
those graph nodes' units, the transit of the relays they read and what their emitters hold, stands
until its coordinator withdraws it and announces no reading, because its coordinator reads what is
left from the ingestor's own node. It has those units flush at once and again whenever something moved
in them since, even when their counts show no work, since a row inside a WASM guest shows in none.
Only the participants of those units owe that flush, and each is asked on its own. One that has not
begun the flush it already owes covers the request with it, one that is flushing flushes once more
when it finishes, and none waits for another. An emitter retrying a destination that is down
therefore holds up its own flush alone, whether or not the question names it. The domain's own
generation ends once no participant owes it, whatever newer flush of its unit one of them owes. Every
participant waits on one announcement of both kinds, and one that is asked for nothing waits on. A
unit that a planned move holds on the node is left out: the move's own drain flushes it and freezes it
once it holds nothing, and a frozen unit finishes no flush until the move ends.

Another question that names graph nodes is answered once what they held on the node as it arrived is
finished. The leader asks it when it [rehearses a topology
publication](#topology-publication-and-its-retry). Nothing is closed for it, so the counts of a busy
unit may never fall to zero, and each part tells what was there first in its own way:

- *Planned moves.* The node first waits until every planned move that holds one of those graph nodes
  there let go of it. It takes the holds as they are registered when the question arrives, those that
  still close or drain their gates included, and waits for the end of each. A cluster node of the
  handoff is asked about every graph node handed over, also about one it runs no unit of yet, because
  it takes no unit over while an earlier move holds the graph node there.
- *Records the ingestors read.* It waits for the older roots of each ingestor unit ([Acknowledgement
  state](#acknowledgement-state)), which cover the records' rows on every node. Records read in
  `MODE NO ACK` begin no root, so only the parts below follow them.
- *Batches in the relays.* A relay counts the batches it took in and those it handed on. The
  question reads the first total once and waits until the second reaches it. What the relay handed
  to its runtime readers on the node stands there until they take it, so the question then waits
  until each batch that stands there at that moment was taken or given up. A batch that waits for
  its branch stands with its processor's unit until the branch takes it, so the question misses none
  between the two. Session subscriptions have no part in it, as in a drain.
- *Rows the units buffer.* It asks each unit for one flush and waits until every participant it
  asked finished a flush that began after the request, or ended.
- *Failed publishes.* An emitter that cannot reach its destination finishes its flush without
  publishing, and records its retry before that. The question therefore looks at the retry after the
  flush, and waits until the emitter holds no message its destination did not take.

A row that one unit's flush sends on would rest in the next unit until that unit's cadence. The
leader therefore keeps the delivery question above standing beside this one, for as long as one
entity gate deadline.

A node asks a third question of this kind itself: when the processors its swap is about to end hold
nothing any more ([The holds of a schedule swap](#the-holds-of-a-schedule-swap)). A row that a WASM
guest keeps back belongs to that. So a question that names graph nodes also registers with the count
of their guests that took in a batch since their last flush, and reads again once such a guest has
flushed or its branch has ended.

#### A paused domain at rest

A change that pauses its domain rebuilds it: every node ends the domain's relays together with its
units and then starts the new graph. Whatever is on its way through the old graph at that moment is
lost, so the change applies only once nothing is. The drain gets there in two steps.

In the first step the units run on, and the drain waits for the outcome of every record. A window or
a WASM guest can still start a result after that. They make it from state no record waits for, and
the clock of a paused domain runs on. For example, a window of 6 seconds that is 5 seconds old when
the first step ends sends its sum a second later, into a relay that may just be ending.

Where the domain runs one of the two, a second step follows, in which they rest. Each node publishes
that course to them and asks each guest once for the flush it is promised at a pause, while the
relays can still carry what it has collected. Then it announces three more facts:

- what its windows and guests have in hand: turns under way, what they collected or buffered, and
  flushes they owe
- whether a record waits on the node for what only another record brings: on `REQUIRED WAIT` for a
  state, in a correlator for its partner, or in a guest that has not decided it yet
- how many rows the domain's graph on the node ever started itself, as a window starts its results

A round of rest ends once every node shows what the first step waits for and no window or guest has
anything in hand. A result has a root of its own, so the drain sees it until its outcome is known,
however far it got. Of what the other graph nodes still hold without a root, the drain counts
nothing, because its end can depend on something that never comes. For example, a batch stays queued
behind a `DETACHED` emitter for as long as the emitter waits on `REQUIRED WAIT`, and an emitter whose
destination is down owes its flush for the whole attempt to reach it. For the same reason a window or
a guest that holds collected input is asked for a flush of its own while another participant still
owes the domain's last one.

One such round can still miss a result. A window answers for the rows it takes in before it starts a
result from them, and the nodes read at different times. So a result can reach a second window behind
the reading of that window's node and fill it there. The coordinator therefore asks for rounds of
rest until two in a row end with the same number of started rows on every node. The order in which a
unit works and a node reads makes that enough. A unit counts a turn as its work before it looks up
its course. A row it starts in that turn counts once the row has a root, and before the unit lets go
of the work. A node reads the work in hand first, then the started rows, then the roots. Take any
result, and the second of the two readings of its node:

- If the turn that would start it begins behind that reading, the unit knows that it rests, so no
  time that runs out starts the result. Only input could, and the one input left is a row without a
  root, such as a `DETACHED` consumer passes on. No drain of a domain waits for those.
- Otherwise the turn had ended by that reading, which found no work in hand, so the reading counts
  the row. The first reading counts it too, because both counts are the same. It read the roots after
  the count and found none open, so the result's outcome was known by then.

A record that waits for another one can wait for a result that a resting window leaves. Take two
windows that feed a correlator. One sends its result just before it rests, and the partner of that
result falls due in the other one, which rests already. Other work can wait behind such a record
too. So as soon as one node shows one whose outcome is open, the drain goes back to the first step,
where the windows run on, and rests again after it. The first step ended without an open record, so
only a result that started between that end and the rest can cause this. The rows a reorderer holds
are no such records, because its `MAX TIME` releases them.

One wait doesn't show. A `DETACHED` emitter or reingestor can wait on `REQUIRED WAIT` with a batch
that has no root, and a record that started in that same short time can be queued behind it. If the
missing state is a result that a window leaves, the drain runs into its deadline. The change then
fails, the domain runs on, and nothing is lost.

Some changes end the state of a window or a guest, as an `ALTER` of a schema it reads does. Nothing
goes on from that state, so its units are told so in both steps and send what falls due until they
end. Two rounds could differ for as long as they do. One quiet round of rest is then enough for the
change to apply.

A resting unit keeps its branches. A branch whose TTL passed, or that is over the limit of its
parametrizer, can hold a result that is due. So while a domain's units rest on a node, the
parametrizer partitions there remove no branch. A scan that comes due meanwhile runs at the first
maintenance tick after the rest. A removal that was decided just before it can still arrive, and the
branch then [sends what it left](#ownership-handoff-drain-before-freeze) as it ends.

Each count of a waiting record rises before the turn that leaves the record lets go of the unit's
work. The end of that work is what wakes the question, so the reading it causes finds the record.

All rounds of one drain share its deadline. A domain without windows and WASM processors has only
the first step. A [stop](./shutdown.md#a-domains-stop) and a [quiesced
backup](./backup-and-restore-architecture.md#the-quiesced-cut) have steps of their own.

The units a change starts rest as well, until a node applies the state in which the domain runs. The
nodes rebuild at different times, so another node can still run the old relays when a new unit
starts. Once the domain runs, an overdue window sends its result at once. A node applies a state one
domain after another and stops at the first change that fails, so it lets the units of every domain
run on whose pause merely ends before it changes any other domain. The drain that follows the change
therefore keeps the units at rest until every node announced a reading, which a node does only
once it applied the change. If a record is unfinished by then, the drain lets the units run on until
its outcome is known, as in the first step. It waits for nothing else, because the change is
committed by then, and a drain that fails takes it back. A new leader that recovers a paused domain
drains it in the same way, also when the step that needed the pause failed before its change applied.

A question can reach a node late, after its coordinator gave up and the domain ran on. The node
remembers the revision under which the units last began to run on, and a question about an older
pause leaves them alone. A leader that lost its leadership can also go on asking while its successor
drains the same pause. A node therefore begins a step only once it sees the coordinator leading, so
no late step undoes one of the successor's. The former leader's own drain ends as soon as that node
sees another one leading.

Six Loom models hold the order of a reading at rest over the production counts, among them
`loom_a_turn_behind_a_still_reading_starts_no_row_in_time`,
`loom_a_row_that_came_and_went_between_two_still_readings_shows_in_the_count` and
`loom_a_reading_that_finds_a_turn_over_finds_the_record_its_branch_keeps` ([Memory-ordering
models](#memory-ordering-models)). Owner tests cover what each node reads and which round follows
which.

The production-owner Shuttle checks
`shuttle_a_paused_domain_question_announces_its_part_drained_once_its_last_work_leaves`,
`shuttle_a_paused_domain_question_waits_for_the_pausing_revision`,
`shuttle_a_cancelled_paused_domain_question_leaves_no_registration`,
`shuttle_a_burst_of_releases_costs_one_more_read`,
`shuttle_a_delivery_question_delivers_every_row_that_arrives_around_its_flushes` and
`shuttle_a_cancelled_delivery_question_leaves_no_registration` explore the registration before the
read, a release between the read and the wait, a row that arrives around a flush, the revision wait,
withdrawal and coalescing. `shuttle_a_request_for_a_unit_is_covered_by_a_flush_that_begins_after_it`
explores a request that falls into a flush under way. Four checks run the wait for what the graph
nodes held beside the owners that let go of it and take more in:
`shuttle_the_wait_ends_with_the_last_of_what_the_node_held_while_it_keeps_newer_work`,
`shuttle_the_wait_outlasts_every_reader_that_has_not_taken_a_batch`,
`shuttle_the_wait_outlasts_every_planned_move_and_what_it_paused` and
`shuttle_a_failed_publish_holds_the_wait_up_from_the_flush_to_the_end_of_the_retry`.

The two questions of a `SYNC` stand the same way, but name one unit and read none of these owners.
[How a sync follows a unit](#how-a-sync-follows-a-unit) and [Copies a sync
follows](#copies-a-sync-follows) say what they register with.

A node's save waits for every domain it runs with one registration of this kind for each domain,
made afresh before each look at them, so work that leaves any of them wakes the save's next look.
The registration also follows the count of schedule applications that ended on the node, those that
failed part way included. An application can replace what a domain ran, so the save's domains drain
again after each.
The report a node owes a stop's owner waits for an announcement of every change of the node's stop
ledgers, registered before it reads its own, and a completed stop's teardown waits for the count of
the publishes on the wire, with the same observer bit. The Shuttle checks
`shuttle_a_stop_release_question_announces_its_node_quiet_once_its_last_publish_ends`,
`shuttle_a_stop_release_question_announces_its_node_quiet_once_its_last_acknowledgement_arrives`,
`shuttle_a_stop_release_question_reads_again_when_an_emitter_begins_a_retry`,
`shuttle_a_stop_settle_question_answers_once_the_confirming_generation_completes`,
`shuttle_a_held_stop_report_answers_once_the_teardown_ends`,
`shuttle_a_teardown_waits_for_every_publish_on_the_wire_to_end`,
`shuttle_a_cancelled_stop_question_leaves_no_registration`,
`shuttle_a_saving_node_looks_again_when_work_leaves_any_of_its_domains` and
`shuttle_a_save_waits_for_every_transport_confirmation_to_end` explore those waits over their
production owners. The counts
publish no new value across locations, so the memory-ordering claims stay those of the drain count's
Loom models. The observer lock is the drain count's existing one, which only registration and
cancellation take; announcements, revision and leadership waits are asynchronous and stay outside
tracked blocking-lock detection.

### A retry or `REQUIRED WAIT` while its domain stops

An emitter that retries a record, or an emitter or reingestor whose front batch waits on
`REQUIRED WAIT`, takes no further input while its domain runs: its task leaves later batches in its
relays, a relay without room holds back the routes before it, and they hold back the ingestors.
That is the backpressure and strict arrival order a running domain wants. While a domain stops it
would hold the stop open for as long as the destination stays away or the required state stays
absent, because every batch behind the retried or waiting one counts as work in motion. The task
therefore takes its queued input again while every node stops the domain: during a stop of the
domain, and during the save of its node when no other node goes on running the domain. Every batch
then moves on until it rests in the emitter or reingestor — in the retry buffer or in the shared
FIFO `RequiredWaitQueue` (`src/runtime/required_wait_queue.rs`) — where it is held work like the
first record, and every other consumer of those relays gets its share.

An emitter or reingestor whose node saves while its domain goes on elsewhere leaves its input where
it is. The other nodes still take in new input for it, and they keep what they hold until its next
owner runs. Taken in now, those batches would only be cut with the node's save, and a source in
`MODE NO ACK` would lose them. A batch the saving node itself holds for it stays in motion there,
so its save waits until it can move on.

Keeping `REQUIRED WAIT` batches in `RequiredWaitQueue` outside dependency resolution instead of
blocking inside the loop lets an emitter or reingestor keep answering force-flushes, keepalives,
drops and retries while parked. When a `ForceFlush` arrives, the task checks the front of
`RequiredWaitQueue` against present state before completing the flush, so state that arrived before
the confirming read releases waiting batches in strict arrival order before the stop can observe
the domain at rest. Before a completed stop or save records what a domain cuts, reingestors freeze
their `RequiredWaitQueue` so late state never releases a batch already counted as cut, and emitters
report their remaining `RequiredWaitQueue` entries alongside undelivered records in `EmitterCut`
once their loop ends. Because waiting batches park without blocking the emitter loop, an emitter
with `REQUIRED WAIT` needs no exception behind a retry: ready queued batches enter the retry buffer
during a stop, and a batch whose state is absent parks in `RequiredWaitQueue` without holding up
the retry.

The task learns of this from the domain's clock. An installation of the clock carries where its
domain stops: nowhere, on this node alone, or on every node that runs it. That value is published
after the committed status and the mark of the node's save it is read from. The task subscribes to
it once, before its first turn. Only while a retry or `RequiredWaitQueue` holds records does it
read the value, before each turn, and wait for its next change beside that turn, so an emitter or
reingestor that delivers touches it for no record. A stop that is called off, or a node that takes
the domain up beside a save, changes the value back, and the task leaves its input in its relays
again; what it took meanwhile stays in its buffer or `RequiredWaitQueue`, in strict arrival order.
A flush or a commit that waits out a retry inline, which only a drain other than a stop's starts,
waits for the same value: it hands its records to the emitter's retry schedule once the domain
begins to stop on its node, instead of finishing its own wait first.

The control plane judges which domains go on elsewhere
(`src/application/scheduling/domains_elsewhere.rs`). Each of them does while another node can take
new work; when none can, only a domain of which a node that stays runs a unit of its own does. [What
waits behind a retry](./shutdown.md#saving-what-the-node-holds) owns that rule. The judgment reads
the live nodes and their runs, the voters, cordons, node records and loss verdicts, and the
committed schedule. The save's owner subscribes to all of them before it reads them for the first
time, begins the save with that reading, and marks the save again after every change that alters the
answer, for as long as the save runs. It waits for those changes and for the instant at which a
silent node stops counting as live, never for a period.

A retry that comes due while the domain stops publishes as usual, so a destination that came back
gets its records. That goes on until the teardown ends the emitter's task, and only the task knows
how its last attempt ended. A teardown that reports what it cuts, a completed stop's or a save's,
therefore leaves the emitters out of the list it takes as it begins, and asks each of their tasks
instead (`src/runtime/emitter_task/cut_report.rs`). It gives the task the deadline to finish by,
asks it, and only then signals the domain's shutdown. The signal's `watch` channel orders the
question before whatever the task reads after it, so the question makes no memory-ordering claim of
its own.

A task that was asked begins no further turn and lets the attempt it has on the wire run to its
outcome. Every attempt to publish or to commit counts itself in the emitter's count of publishes on
the wire before it begins, and leaves that count only once the outcome of each of its records is
applied. The task registers with the count before it reads it, so the end of the last attempt wakes
it. Every attempt ends by the deadline the teardown gave, so this wait has no limit of its own. The
loop then ends, and the task answers what it still holds: the records in its buffer, given up or
staged for a commit as undelivered, the batches it had taken and not buffered as batches in hand,
and whether the deadline ended an attempt. The teardown reads the answer once the task has ended,
and the node reports nothing before the teardown ended. A record is therefore either confirmed, and
gone from what the emitter holds, or in the answer. Only an attempt the deadline ended leaves open
which of the two it is, and the answer names it.

A record can also fail while the teardown goes on: its destination refuses it in the last attempt,
or its `GIVE UP AFTER` passes. An error arm would send it into a relay whose batches are listed
already. So before the teardown lists what the rest of the graph holds, it tells every emitter to
keep its failures. Such an emitter runs no error arm, refuses the record to its source, and counts
it in its answer. An arm that began before that finishes its record as usual, and a buffered error
route that can no longer hand a record of an emitter to its relay adds it to the emitter's count. A
save reads the graph of a domain in the same step that signals the domain's shutdown, with the
ingestors ended, so nothing a processor releases later is counted a second time in an emitter. It
signals every domain before it waits for the first, because all their emitters share one deadline.

An enforced stop asks nothing. It lists what its emitters hold as its teardown begins and ends their
tasks wherever they are, so a destination may have taken a record it lists. Every other teardown
reports no cuts, and ends the task at the signal as well.

The checks run the production emitter task, relay, drain questions and teardown together. In
`shuttle_a_stop_rests_with_everything_behind_a_retry_that_began_in_its_drain` a publish that waits
for a consumer turns into a retry as the stop begins, at any point of the three questions of its
drain, while more batches wait in a relay: the drain comes to rest, and only with every record in
the emitter. `shuttle_a_stop_cuts_exactly_the_records_a_returning_destination_did_not_take` and
`shuttle_a_save_cuts_exactly_the_records_a_returning_destination_did_not_take` let the destination
come back at any point of the drain and the teardown, so a retry ends or a new attempt begins beside
the teardown's question: each record is either delivered or on the list of cuts, exactly once. The
outside system, its driver and its network are outside these claims; a record whose answer is lost
on the wire stays an uncertain outcome, as it is without a stop.

### Emitter payload assembly

One emitter task owns the released carriers and their flush order. Its batch packer borrows each
carrier's source relay, branch key and ordered metadata while it prepares selected Arrow
rows. It clones the Arc-backed Arrow batch once per carrier passed to the packer; no row
acquires a lock or increments an Arc reference count for source identity. The open candidate holds
at most `BATCH MAX MESSAGES` prepared members and is sealed on metadata or source changes, a failed
member, or the message-count limit. Each encoding attempt uses the codec's bounded writer under
`MAX SIZE`. The emitter retains original batch and row membership for acknowledgements and errors.

An emitter evaluates only envelope clauses its entity declares and retains their prepared values
with the payload in its pending work, so a retry uses the same envelope and input-row identities.

An explicit record key is evaluated while the source branch is available. Its typed STRING or
BYTES value and the source partition ordinal belong to the retained envelope, so every attempt
uses the admitted values. The execution plan carries the resolved source partition count for
`PARTITION FROM BRANCH`; changing that count changes the plan. The source relay and branch remain
independent packing fences even when the transport key is absent.

Pulsar selects a destination partition through its driver's routing callback. One emitter task
owns the current send's ordinal and sets its selected atomic immediately before handing the
message over. The pinned driver calls the callback synchronously under that task's exclusive
producer borrow, before awaiting the selected partition producer. The callback only reads the
ordinal; it neither publishes another value nor supplies a wakeup. Relaxed ordering suffices for
this scalar in the same send. The shared handle satisfies the driver's `Sync` callback API and
does not transfer write ownership to a producer task. This keeps the driver's partition producers,
connections, queues and receipt ownership intact. Deloxide observes no blocking lock on this
path, and the callback makes no cross-location publication or wait-and-notify claim.

A record emitter prepares its external bytes once before retention, including when a payload carries
one row without `BATCH`. A Sentry envelope therefore keeps its event identity and complete bytes
across retries and connector replacement; preparation adds no shared owner or synchronization.
A payload offered to the emitter stays in the same task's buffer until the emitter answers for it. The
task marks each member row prepared, and the one answer for the payload resolves every member: a
row resolves once, so neither a repeated answer nor a later attempt resolves its acknowledgement
share again. An HTTP emitter's prepared request is such a payload with exactly one member,
retained by the same owner with its body bytes, so its answers follow the same
rules, and so is an OTEL emitter's Export request, retained with the protobuf bytes its connector
prepared and the rows they carry. No lock guards this state; only the emitter task touches its
buffer, and resolving a member is one operation on the lock-free ACK tree. A confirmed payload's members are acknowledged
in the same step that releases the payload, while a rejected payload's members return to pending
until their message errors are delivered, so an attempt its stop deadline cuts short leaves every
member either resolved or still owned by the buffer.

The task publishes two counts of what it holds through one handle its start resolves, each an atomic
of its own that only the task writes. The messages it holds count every batch whole until the task
lets it go, together with what its connector staged. Drains, entity gates, the stop's view and the
task's own loop read it for whether the emitter is at rest, so none finds it at rest while a batch
of it is unfinished. The undelivered messages leave out each row as it resolves, after its source is
answered: a stop reports them. A row a connector staged is counted by the buffer until the
connector's own number is read and by that number afterwards, so it counts once. Observers read the
two counts on their own and rely on no order between them: a view that finds a batch held and no row
of it undelivered keeps the emitter in motion, and reports nothing cut.

The same task owns retention of the branches whose work it holds, with each source relay's typed
TTL and LRU limits. Retirement removes only that source's matching branch work. Any compaction
of private storage positions remaps every surviving prepared store together: codec payloads,
native client payloads, HTTP requests and row requests retain their contents and logical members.
Rows already delivered remain counted once; unanswered discarded rows are not acknowledged, and
rows transferred to a staging connector keep that connector's commit and acknowledgement owner.
A pending materialized-state wait is part of this ownership and cannot resume after its branch
expires. Retry keepalive retains only surviving host and connector obligations, without moving
its physical retry deadline. Retention records exist only for held work and are volatile with
the buffer.

The task also owns one physical keepalive beat for buffered or connector-staged acknowledged
work. It retains no additional ACK roots, includes new input without copying the growing buffer's
obligations, and reads the current obligations only on a due beat or branch retirement. Hot input
does not move the deadline, and a pending materialized-state future stays pinned across beats.
An active retry uses its existing keepalive owner; an empty host and connector disarm the beat.
Each beat, and each beat of an active retry, waits the committed alive interval it reads from the
task's kept timing publication as it is armed.

Terminal teardown races the whole emitter task against its domain shutdown signal. It can cancel
an in-flight connector await after the graph drain budget expires, dropping the task's volatile
payloads and ACK guards together. That cancellation cannot resolve a member as delivered; an
acknowledged ingestor retains its own redelivery boundary. Entity-pause swaps do not use this
terminal cancellation: the old task must complete its deadline-bounded stop before the new task
starts. A teardown that asks the task [what it still holds](#a-retry-or-required-wait-while-its-domain-stops) cancels
nothing on the wire before its deadline.
The Shuttle check over the emitter's prepared payload and ACK owner races a connector await with
the terminal shutdown signal and asserts that dropping an unanswered request leaves its attached
ingestor unacknowledged.

### Kafka ingestor control execution

Kafka ingestors and partition inspectors take a node-wide connector permit before dispatching a synchronous driver operation. Each job
keeps its consumer, reservation and permit until the native operation exits. An asynchronous semaphore gives each consumer one control-operation turn; the admitted
closure retains that turn until it exits, so cancelling an assignment cannot let a following
assignment, seek or unsubscribe overtake its native mutation. The same client deadline bounds
waiting for this turn and for a connector permit. A full semaphore holds the job back in arrival order. Cancellation checks between partitions stop
further work, while a native call already running retains its permit. Consumer-group commit
ownership is separate: it is installed before awaiting its
answer and survives cancellation of that await; another commit first consumes that exact answer.
This uses the existing semaphore adapter and makes no new memory-ordering claim. The registered
`shuttle_occupied_connector_leaves_ordinary_blocking_and_consensus_execution_untouched` check holds a
production connector permit while ordinary I/O and consensus jobs complete, then verifies permit
and byte-reservation return.

The consumer an ingestor or inspector shares with its jobs, and the producer an emitter shares with
its finish's flush, are each destroyed by one more blocking job with a connector permit, which their retirement
submits once the last handle is dropped and which waits for a place rather than being refused; see
[Kafka client retirement](./connector-contract.md#kafka-client-retirement). The retirement takes no
control turn, since no job holds the client any more, and adds no synchronization of its own: the
shared pointer's own count decides which drop is the last, and the job enters the executor through
its existing wait for a place. A resume that opens a producer in place of one librdkafka ended waits
for that job through a oneshot channel whose sender the producer holds and drops once librdkafka
destroyed it. Native broker waits, the destruction's included, are outside Shuttle
and Deloxide's lock detector; the ordinary connector and retirement regressions and the
one-/three-node stalled-broker and retirement scenarios own that evidence.

An ingestor's typed metadata remains attached to its transport message. The host visits only fields
the accepted programs request; a failed field projection stays with that message and its error
path. The visit creates no branch-wide metadata map or shared publication.

Kafka record metadata stays with its owning message until the host has projected the fields its
programs read. Keys are borrowed, timestamps are typed when a visit hands them over, and metadata
visits add no lock or shared state. A timestamp no `DATETIME` holds is handed over as
unrepresentable, which the ingest group refuses through the message-error path its other admission
refusals use. The `kafka-record-metadata` Bolero property holds the complete row, out-of-range
timestamps included, and its retained replay to the source record. The registered
`scenario.kafka-record-*` and `stress.kafka-record-*` workloads read all new fields in every ACK
mode, distinguish tombstones from empty values, drive event time through two branch windows, and
refuse a record whose timestamp no `DATETIME` holds only where a route or `TIMESTAMP AT` reads it,
beside tracked ingestion, refusal, acknowledgement and lifecycle locks. Driver polling and metadata
conversion remain outside Deloxide's lock detector; the ingestor-host Shuttle checks retain their
existing intake and settlement scope.

RabbitMQ delivery metadata stays with its delivery in the same way. The visit borrows the envelope
and every basic property, adds no lock or shared state, and hands a timestamp no `DATETIME` holds
over as unrepresentable, which the ingest group refuses through the message-error path its other
admission refusals use. The `ingest-metadata-projection` Bolero property holds the projected values
and refusals to their messages. The registered `scenario.rabbitmq-delivery-metadata`,
`rabbitmq-redelivered-metadata`, `rabbitmq-timestamp-event-time` and `rabbitmq-timestamp-refusal`
workloads, and their `stress.` forms, read every field in both ACK modes, observe a redelivery,
drive a paced window from the producer's timestamp and refuse a timestamp beside tracked ingestion,
acknowledgement and lifecycle locks. The AMQP client's reader, metadata visits and the async
refusal step remain outside Deloxide's lock detector.

MQTT publish metadata and user properties stay with the packet their message owns until the host
has projected what its programs read, and visiting them adds no lock or shared state. The
`mqtt-publish-metadata` Bolero property holds the complete row, the headers and their retained copy
to the decoded and admitted packet. The registered `scenario.mqtt-*` and `stress.mqtt-*` workloads
read every field through a real broker on one and three nodes, in `NO ACK` and `ACK SEQUENTIAL`,
beside tracked ingestion, acknowledgement and quiesce state, and include a broker redelivery and a
buffering quiesce. Driver polling and the event-loop task remain outside Deloxide's lock detector;
the ingestor-host and MQTT driver Shuttle checks retain their existing scope.

### Kafka ingestor rejection floors

A Kafka ingestor under `OFFSET BY CONSUMER GROUP` records the earliest rejected record of every
partition it rejects in its consumer's context, before it seeks the partitions the consumer is
still assigned. The context's rebalance handling starts each partition the group assigns at its
floor, so a revocation that loses the seek, from a rebalance, the host leaving and rejoining the
group, or a lapsed group session, never resumes the partition past the rejected record. A commit
that passes the record forgets the floor, and an eager assignment that omits a partition forgets
its floor, since another member now resumes it from the committed offset. The floors sit behind one
thread-blocking lock per consumer: the ingestor takes it once per rejection and, while a floor is
outstanding, once per acknowledged batch, and the rebalance handling takes it once per assignment.
librdkafka serves a rebalance only while the ingestor polls for its next batch, and the host never
polls while it rejects or acknowledges, so the lock is never contended. No guard is held across an
await or a driver call that waits on the broker: under it, the rebalance handling only sets the
start offsets of the assignment list in memory. The registered
`topic::ingestor::rejection::shuttle_tests::shuttle_a_rejected_record_is_read_again_whenever_its_group_takes_the_partition_away`
and
`topic::ingestor::rejection::shuttle_tests::shuttle_a_commit_past_the_rejected_record_lets_the_group_resume_from_the_committed_offset`
checks let a coordinator task decide a revocation and an assignment at any point of a rejection,
serve them in the ingestor's polls as librdkafka does, and hold that the first record read again
from the partition is the rejected one, and that once a commit passes it the record after the
committed one is read next. Native consumer-group traffic is outside Shuttle. Deloxide's detector
tracks the floors' lock, which the lane's refused-commit shutdown workloads reach at assignment, at
the rejection of the refused batch and at the commit that reads it again; the mock-cluster
regressions and the one- and three-node broker restart scenario own the driver evidence.

The same lock keeps which partitions a
[rate-limit return or read hold](./connector-contract.md#read-budgets-returning-excess-reads-and-rate-limit-holds)
paused, from the job that pauses them to the job that resumes them, and whether the driver refused to
pause one the group assigned. Returning excess read positions on `PAUSE` records their earliest
offsets in `RejectionFloors` under that same lock, pauses the assigned returned partitions
immediately, and seeks them back to those offsets; the next read resumes both return-paused and
hold-paused partitions while leaving inherited topology pauses intact. A connector worker takes the
lock to record the partitions before it asks the driver to pause them, both as a return or hold
starts and for each assignment during it, to note a refusal, and again to read and to forget them as
it resumes them. The ingestor takes it to read that note before it polls a consumer it already paused.
The job of a hold that was stopped may hold the lock beside the ingestor, which then waits no longer
than it takes to copy one set of partition numbers. On the host side, the registered
`runtime::ingestors::connector::shuttle_tests::shuttle_a_pause_and_return_preserve_prefix_return_order_and_immediate_stop`
check explores interleavings between an acknowledged split batch, prefix settlement, `return_positions`,
a rate-limit pause, and a concurrent `STOP`, verifying that accepted prefixes confirm before returning
suffixes, failed prefixes return suffixes before rejecting the prefix, and `STOP` ends a pause
without starting another read.

### Kafka producer retention

A Kafka emitter counts the records its producer holds itself, because librdkafka's own out-queue
length also counts the errors, statistics and unserved delivery reports waiting in the producer's
queue. Two parties change the count. The emitter task adds a record just before it hands the record
to the producer, through the retention the record's delivery opaque carries. librdkafka gives that
opaque back exactly once, and dropping it removes the record: on the emitter task when the producer
refuses the record, or on rust-rdkafka's polling thread once that thread serves the record's
delivery report, before the report reaches a confirmed publish awaiting it. The count is one
standalone atomic counter changed by read-modify-write, and a finish reads it by read-modify-write
too, so it reads the latest count. No other location is published through it, so it carries no
memory-ordering claim and has no Loom model. One task waits on it at most, the emitter's finish, for
the count to reach zero and no longer than the finish's deadline. The wait registers its waker
before it reads the count, and the retention that takes the count to zero wakes it: registering
acquires what an earlier wake released, and a later wake reaches the registration, which is the
atomic waker's own contract. A record is retained no longer than librdkafka holds it, so the
producer's `queue.buffering.max.messages` bounds the count and the opaques behind it. The Shuttle
checks listed under [Protocols and their checks](#protocols-and-their-checks) race hand-overs and
counts against a task that serves reports, the delivery callback's own order against the publish
that reads its report, and a finish's wait against the last report.

### Branch processor state

A partitioned processor has one supervisor per `NodeUnitRef`, which reaches its branch parts
[through its partition's view](./branch-owned-runtime.md#where-a-branchs-parts-live). The
parametrizer partition holds the one mutable branch registry for the partition. It serializes
place requests in arrival order, publishes one immutable revision for each removal and creation,
and supplies one view per cluster node through typed interconnect messages. Only the partition
owner changes the registry and table behind its async mutex, and it never holds that mutex while
another partition answers [a claim](#partition-transitions-and-key-claims). Followers read immutable
published views; there is no synchronous shared owner operation for Loom to model.

The owner tells every follower about a change before it answers the request that caused it, and it
holds its mutex meanwhile, so other placements and activity reports of the partition wait for the
followers too. What it tells them therefore travels on
[stream slots of its own](interconnect.md#traffic-and-resource-isolation), which no waiting
placement or report can hold. The owner records the table revision each follower confirmed. A
follower that confirmed the revision a change follows gets the change alone, and every other one
gets the complete table: one that missed a change because its request ended early, one that was out
of reach, one that enrolled or was rescheduled, and one that holds the table of the owner's earlier
run. The record changes only when a follower answers, so news that was cut short at any point leaves
its follower behind, and the partition's next request or its maintenance brings it the complete
table. A complete table replaces a view only when no other news arrived while its pages were
fetched, so one that arrives late never takes back later news. No placement and no report waits for
a follower that is out of reach or whose node answers that it runs no graph, and a follower that
fails does not keep the news from the others. Only the forget of a key that [moved to another
partition](#partition-transitions-and-key-claims) can wait for such a follower too, if its node may
keep state of the key.

An owner knows most of its followers as soon as it is installed: the domain's schedule names every
node that runs a unit of the domain. So a new owner, and one whose process started again, need no
word from these nodes first. The node of an entry point that runs no such unit follows from its
first place request on. That can be any node, because a server endpoint listens on all of them. A
follower stays one for as long as the owner is installed.

Each new key waits until the followers have heard of it, so an owner follows up on nobody who can do
without the table. A node that only listens for the domain's input, and one that only has sessions
that read a relay of the partition's branches, can still hold something of a branch. The owner asks
the first before it ends a branch, and tells the second that it did, and no key waits for either
([Nodes without a table](#what-a-branch-has-in-motion)). Say a server is stopped that runs no unit
and only has an HTTP endpoint open: a record with a new key goes on at once, although the cluster
takes some seconds to notice that the server is gone.

A follower that was out of reach waits for neither a request nor the next maintenance tick. The
partition's maintenance task also wakes when membership lists a node again, which the transport
announces after it published the membership, and brings every follower that is behind to the
owner's table. The task subscribes to these returns before it first looks at its followers, and
returns that come together cost one round. The tick stays due when it was.

A follower does not know what it missed, so its view alone cannot show that a branch ended. A
supervisor that restores branches therefore asks the owners of the tables that decide about them,
once it has read which branches those are. Until an owner has answered, its table decides nothing
about a restored branch, whether it names the branch or leaves it out, as on a node that holds no
table yet. A follower asks with the revision it holds, and the owner answers under its mutex: at
once when the follower confirmed the present revision, and otherwise once the follower has taken the
complete table. The node keeps one question at a time for each table. Supervisors that wait together
share the next question, because an answer covers only those that had read their branches before its
question left. A complete table that the node began to fetch after that covers them as well, so they
go by it from its arrival on. One confirmation is enough for each restore, because whatever the owner
decides later reaches the view as news. A table that this node decides itself needs no question, and
neither does one that this node installs later, because its owner sends it then.

While the partition count changes, a branch of the unit can be in the table of any partition of the
two counts, so the supervisor asks about all of them:

- The table of the unit's own partition decides at once about each key of the unit that it names. It
  also decides alone about a key that both counts place in the unit.
- A key that the change brings to the unit can be missing from that table although its branch goes
  on. The server that had taken the key over can be lost for good before any replica of the partition
  had a registry with the key. The partition's next owner then starts without it, and takes it over
  again from the former partition, which still has the branch. So the supervisor ends such a branch
  only once every owner has answered and no partition's table names it.
- A branch that the unit still holds for another partition waits for every answer as well, and for
  two rounds of them. A branch can move between two answers of one round, after the owner of its
  next partition answered and before the owner of its former one does. Neither table names the branch
  then, although it goes on. The second round begins once the first has ended, and the next
  partition has the branch by then. So a table of the second round names the branch, even if it goes
  back to its former partition meanwhile. A branch that had yet to move at the first answers is in a
  view since, and that view [notes when it leaves](#partition-transitions-and-key-claims).

From the moment a unit asks, the node also lists no branches by such a table until it is as new as
the unit needs it, because the table may lack a branch the unit restored, one whose row it [took
while the owner was out of reach](#relay-branch-parts), or one it [takes over from another
partition](#partition-transitions-and-key-claims) (`Runtime::settled_branch_table`). While the
partition count changes, an answer about this table alone is not enough. The two rounds above have to
end first, over all partitions that a branch of this one can come from
(`Runtime::locate_branches_among`). A page of a
[state read](#finding-the-branches) waits for that (`Runtime::until_branch_table_settles`), whichever
unit of the partition it is about. It takes part in the question itself, so a unit that ends before
it got its answer leaves nobody waiting. A [state change](#state-changes) does not go by such a table
either, and has it confirmed itself. A unit asks before anybody can find its restored branches: a
relay's unit before its task starts, a processor's before it tells that it has restored them. A read
or a change of its state looks at the table only after that.

The question holds up no input. It runs on a task of its own, and the supervisor waits for its end
beside its other inputs. It ends with the supervisor, or when a plan takes the partition away from
the asked owner. While the owner's node is gone, the question waits for its return. An owner
that refuses, as it does while its node still installs the partition, is asked again after
`--ownership-handoff-poll-interval`. The question doesn't hold up the supervisor's end either. A plan
that installs the partition anew can wait for a unit to hand its branches over [before it installs
any partition](#the-holds-of-a-schedule-swap). The owner may have gone on to the next partition count
by then, and answer nothing about this one any more.

A materialized relay's unit can also receive a record of a branch that its table does not name while
it cannot ask the owner. The owner tells the followers within its reach that the branch began, and
one of them delivers the branch's first record to a node the owner does not reach. The unit keeps
the record, because an owner nobody can reach never costs a value. Before it stores the record, it
marks the tables that decide about its branches, as a unit that restores branches does
(`RelayStateRun::admit_key`). So whoever can find the record already, a page or a change, waits for
the owner's answer and does not leave the record out. The unit takes part in the question [for the
rows it could not find a branch for](#relay-branch-parts), beside its work, and holds up no
input. A processor's unit keeps no such record: it waits for the owner before it hands a batch to
its branch.

An entry point waits with one source record and its acknowledgement while a new key is placed; later
records in an already accepted input stay behind it. For each output relay, the ingestor keeps
consecutive runs of each key in source order, so records for A, B and A cannot become an A batch
followed by a B batch before this wait. Relays may deliver different branches in another order after
their entry points admit them. A processor's branch and its unit wait for the owner in the same way
with a batch that no branch on its node counts; the batch stays in its place in the relay meanwhile.
A stop ends both waits, as [Branch-Owned Runtime](branch-owned-runtime.md) describes: the stop's
signal is an input of every wait for an owner, beside the owner's answer, the retry after a failure
and the end of a [planned move](#moving-a-parametrizer-partition).

A processor follows the published incarnation and never
chooses its own capacity victim or expires a branch. Its retained
template names that exact unit for state, quiesce accounting and ownership freezes. Domain routing
publishes plans under those same unit identities, while prepared engine artifacts are shared by
the logical node. A unit move replaces only that unit's task and placement handles.

A runtime reader registers with a relay under the identity of its graph node, for the whole relay or
for one of its units. The relay keeps one immutable list of the readers of all its units, and each
unit one of its own, so a processor unit gets only its partition's batches and no batch is broadcast
to sibling units for them to filter. A registration lives as long as somebody holds an end of it:
the task that reads, a task that reads one branch, or a change that replaces the reader's task.
While it lives, a reader that registers again under the same identity takes it over with every batch
that waits in it. Once the last holder is gone, the batches it has not taken are refused, and so is
every later one.

A sender waits for its place first and reads the lists of readers only then, so a reader that joined
during the wait gets the batch. The batch enters in one step under the lock of the branch's part:
into the inbox of every reader here, and onto the queue of every other node that has readers. A
reader that joins during that step comes before or after it as a whole, so all readers of a branch
see its batches in one order, and the number of acknowledgement shares always fits the readers that
got one. The place is free again once the last reader has taken its share and the last delivery to
another node has left the queue. The Shuttle check
`shuttle_a_batch_racing_a_joining_consumer_reserves_a_share_for_every_delivery` races a registration
with that step.

A unit's route to another node combines that node's readers of the whole relay with those of the
unit, so each node gets one delivery, which names its readers. Nodes that ask for a batch while its
encoded body exists share that body, and it is encoded again for one that asks later. Replacing the
readers elsewhere ends only the channels of the nodes that have none left.

Partition dispatch gates, drain observations and branch freezes select the same unit. A partition's
transit counter also advances its relay's aggregate admission sequence, so whole-domain drains keep
their observation ordering. A drain of one unit counts what the readers registered for that unit
have not taken; what a reader of the whole relay has not taken belongs to that reader's lifecycle. A
sender that is cancelled gives back its turn or its place exactly once, and the next in line gets
it. A reader of the whole relay keeps its registration through a sibling unit's handoff. The
preceding owner counts a batch as on its way until each reader here has its share and each other
node has taken its delivery, and before the receiving node confirms a routed batch or subscription
delivery with `RemoteAckOutcome::Ack` it takes a turn on its branch's part so places are granted in
turn order and dropping an early turn on cancellation or refusal wakes later turns. Planned moves
therefore need not wait on a stuck staying reader, while the next owner's deliveries still append
after every earlier-confirmed batch in those retained registrations, preserving order for each
concrete key. Under failover or forced recovery, where the former owner was not drained before the
new owner started, earlier-confirmed turns still precede later ones on the reader's node, but
unconfirmed batches still arriving from the former owner or retried by a source are not ordered
across the disruption boundary until the former owner stops delivering.

Each branch of a processor has one task and one mutable runtime. The task handles one batch at a
time and takes turns between the processor's input relays. Different branches have different tasks
and execute independently. A processor registers as a reader whose branches read for themselves. A
batch whose branch has a task attached goes into that task's own inbox. Every other batch waits with
the unit's registration, unread and in its place. A task that attaches gets every waiting batch of
its branch in order, and one that detaches puts what it has not taken back ahead of the later ones,
so a branch that starts, moves or lets go loses no batch and none overtakes another. A new lifetime
of a key begins to read only once no earlier lifetime holds the unit's part of the branch.

The unit lets a branch read through an offer that the branch's task leaves with its handle, and that
is taken once. A branch's task that finds a batch of another lifetime of its key leaves a new offer
first and then lets go of its inputs; the unit decides about the batch, and only the unit refuses
one. Two bounded protocols connect a branch's task with its unit's loop, both keyed by one branch of
one processor unit, and no guard of either crosses an await. One is that offer. The other is the
record of the branch's latest input: the task records an input and counts it as a change of the
unit's lifecycle in one step, so a lifecycle read at a revision holds every input that revision
counts (`shuttle_a_lifecycle_read_at_a_revision_holds_every_input_the_revision_counts`).

A unit takes its part out of a branch before it ends the part's runtime, so the branch's lock is not
nested over branch execution.

The branch's lock is a bounded protocol. Its key is one lifetime of one branch on this node. Only
what serves that branch here takes it, each for one synchronous access to its own part: a unit, and
whatever binds to a relay's part of the branch. A sender or a reading task keeps the part it bound,
so its further batches do not take the branch's lock. No guard crosses an await, and no unit takes
another branch's lock while it holds one. Dropping the links to earlier lifetimes that hold nothing
takes a newer lifetime's lock before an older one of the same key, never the reverse. A unit reaches
the lock through the branch it resolved, never through a collection of branches.

### Deduplicator keys

A deduplicator keyspace belongs to the task for one branch. That task prunes, reserves, and
releases keys directly. When the keyspace changes, the task marks it dirty and periodically
publishes an immutable generation whose key allocations are shared with the live keyspace.

Snapshot persistence, replication, ownership handoff, and a replacement branch task read the last
published generation. They never read or lock the live keyspace. Publication follows the first
change after the previous one, at most once every publication interval, and occurs before a
handoff checkpoint and when the branch stops, so snapshot encoding can proceed while the current
task continues processing rows.

Each generation names the incarnation of the branch its keys belong to. When the parametrizer
partition removes the branch, its task drops every key and publishes a generation without keys,
which the snapshot task writes as the branch's last checkpoint and offers to the replicas. The unit
applies the removal only once that task has ended: it then drops the state's replication route, its
catalog registration and its entry in memory, and only then hands the branch key's next record to a
new branch. The empty checkpoint keeps the place's revision: replicas order checkpoints by revision,
so the next lifetime publishes after every copy its predecessor left. A key whose claimant had it
released has no task left at its former unit, so when the partition removes that branch, the unit
writes the empty checkpoint itself. The same holds for an inferencer's tensors and a window's rows.
It holds for the records a correlator waits with too, except that none of its keys is ever claimed:
a partition count change waits until no correlator holds a record, so a key simply starts anew in
its next partition.

The keys follow [the lifetimes of their branch key](#the-lifetimes-of-a-branch-key). An earlier
lifetime's keys are withdrawn by publishing a generation without keys before the branch takes input.
Unparametrized work has no branch to remove, so its generation names no incarnation and it continues
from whichever one it finds.

### The lifetimes of a branch key

A parametrizer partition numbers the lifetimes of its branches in the order they begin, so a key
that returns after its branch ended belongs to a new lifetime with a higher incarnation. Each
partition counts by itself. While the partitions of an external producer change, [two of them can
have a branch of one key](#records-of-one-key-in-two-partitions), so a lifetime that begins then takes
its number from the range of its partition epoch. The range of epoch `e` starts at `(e − 1) × 2^48`,
above every number an earlier epoch gave, and `EpochLifetimes` in `nervix-branches` owns it. So no two
of those branches share a number, and a number tells whether its branch began during the change. A
deduplicator's keys, a window's rows, an inferencer's carried tensors and a correlator's waiting
records are each published under
their branch key, named with the incarnation that published them. One rule, `BranchLifetime` in
`nervix-branches`, decides what a branch does with the state it finds under its key:

| The state's incarnation | When the branch opens its state | When the unit builds the branch for its key | When the partition removes the branch |
| --- | --- | --- | --- |
| The branch's own | Continues from it | Continues from it | Withdraws it |
| A later one | Leaves it | Withdraws it | Leaves it |
| An earlier one, or none | Withdraws it | Withdraws it | Withdraws it |

- **An earlier incarnation's state is withdrawn.** That covers a node that ended between a removal
  and the branch's last checkpoint, and a promoted replica whose copy predates the removal.
- **A later incarnation's state stays with it.** A unit saves its list of branches on its own
  schedule, apart from the state its branches save, and arms each save one
  `RUNTIME_STATE_SNAPSHOT_INTERVAL` after the last, while every branch's state follows the interval
  in force. A save of the list can also be late or fail. After a crash, the unit can therefore
  restore the branch that the key's present one replaced. That branch starts empty and leaves the
  present branch's state as it is: its checkpoint publishes nothing over it, and its removal
  withdraws nothing. The present branch, which the unit builds again when the key's next record
  arrives, continues from the state it saved.
- **A branch the unit builds for its key withdraws every other incarnation's state**, a higher one
  included, because a partition that lost its branches numbers them anew. It keeps its own.

Each kind applies the rule where it opens, builds and removes its state: the deduplicator's keyspace,
the window's restore, the inferencer's carried state, and the publisher of a correlator's records. A
window and a correlator read the incarnation of a sealed copy they cannot open as their own from the
copy's header alone, without opening its sections. The rule
is a synchronous decision over two full-width incarnations, and the Kani proofs
`branch-lifetime-own`, `branch-lifetime-order` and `branch-lifetime-creation` prove it.

### Periodically snapshotted branch state

[Saving State](./shutdown.md#saving-state) says when the state of a branch is saved and copied and
what that protects against. This section describes who does it. `ReplicatedBranchState<C>` is the
shared data-plane owner for the published state of a deduplicator, window, stateful inferencer,
reorderer, correlator or WASM processor branch. Its snapshot codec selects the immutable published
value and implements persistence; the owner retains the placement, `PublishedGenerations`,
`CheckpointReplication` and branch checkpoint-catalog registration together. Publishing replaces the
generation before recording its revision in the catalog, and persistence advances only after the
codec's write succeeds. Dropping the state drops its exact catalog registration. The concrete
deduplicator, window, inferencer, reorderer, correlator and WASM guest state types are
specializations of this carrier, and none wraps it in another allocation or shared handle. Their
live state, snapshot codecs, branch-incarnation checks and restore/rebuild logic remain with their
processor owners.

`PublishedBranchState` selects the concrete state at composition and forwards publication and
persistence to that owner. The shared writer in `state_replication/tasks.rs` is woken by the
branch's own signal: once when the branch's live state turns dirty after a publication, and at every
publication. The branch task sets the dirty mark and clears it as it publishes; only that task
writes the mark, so a change while the state is already dirty costs one load and no wake, and the
wake's own synchronization orders the mark before the writer reads it. Every branch but a guest's
sets it before anything the change produces leaves the branch, an acknowledgement or a result, so
whoever has seen one of these finds the change marked or already published. The writer requests a
dirty branch's publication no sooner than `--runtime-state-publication-interval` (1 second by
default) after the previous request, persists a publication it has not saved at the snapshot
cadence, and persists its last publication when the branch stops, even when its task is already
gone. A [save on request](#saves-on-request) publishes and persists at once. A clean branch whose
publication is saved holds no timer. A window codec, a reorderer codec and a correlator codec write
a copy of one section from memory and a larger one section by section; the deduplicator keeps its
resident key checkpoint. Neither a snapshot nor a replica takes the live branch state from its task.

A stateful inferencer publishes the native tensor generation of each admitted batch that
advanced its state, before the batch's outputs leave the branch. The publication retains the
immutable native tensors; encoding extracts their shapes and exact float bits behind the data-path
semaphore. It neither copies tensors per output route nor routes them through Arrow. Capturing a
generation retains that exact value while later model invocations advance the branch. The final
write uses the same carrier, and eviction publishes an empty generation before its exact replication
route retires. Restoration validates the snapshot frame, model identity and branch incarnation
before installing native tensors into a new session. See [Inferencer State And
Recovery](./inferencer-state.md) for the carried state's contract.

The replicas of an inferencer ask for its state while the branch goes on, so the owner tells each of
them of another generation, and storing one for the second replica replaces the one the first still
has to fetch. The branch's snapshot codec therefore owns its `DescribedCopies`
(`src/runtime/described_copies.rs`): what each replica was told of last, and a held copy in the state
store of every generation that was replaced since. Two pieces of synchronization guard it, both
scoped to that one branch's state and never to a node:

- The *turn* is an async mutex. The snapshot task, a replica's question and a handoff's capture each
  take it before they replace the branch's stored copy, and a question takes it once more to tell its
  replica of the copy the store selects. Whoever replaces the copy reads the newest generation only
  once it has the turn, and first has the store hold the present copy if a replica still has to fetch
  it. The turn goes with the generation into the storage job, so a caller that stops waiting never
  lets a second write start beside one that already runs, and a wait for the turn ends with the jobs
  before it. The branch task never takes it, so no batch waits for a replica. A fetch never takes it
  either: the replica that fetches holds memory for its first chunk already, and whoever has the turn
  can be waiting for memory of the same class.
- The *entries*, at most one for each replica the unit's assignment names, are behind a
  `sync::blocking` mutex that is held for one short read or change, never across an await and never
  while a held copy is released, because the release takes locks of the store. An entry of a node
  that is no longer a replica goes with the next write.

A copy is recorded as held before a newer one replaces it, and a fetch reads the store first and the
entries second, so a fetch that no longer finds its copy selected finds it held. A question whose
turn comes after another one's write is answered with the copy that write stored, unless the branch
was newer still when the question arrived, so replicas that ask between two batches share one write.
The write of a question doesn't count as the periodic one. The snapshot task finds the generation on
the disk when its own write is due, records it without writing it again and announces it, which starts
a new round for a replica whose fetch failed on a branch that has gone quiet since.

A WASM branch publishes the bytes its guest saved after every callback, without copying them. It
does so once the callback's rows have left, which a [save on request](#saves-on-request) takes into
account. These publications run ahead of the offers: publishing marks the branch changed, and only
the first publication after an offer wakes the snapshot task, so the saves in between cost neither a
catalog change nor a wake. When the branch's publication is due, the task has nothing to ask of the
branch task. It clears the mark with a swap, then reads the newest save, and records that revision
in the catalog, which offers it. A save made before the read is covered by this offer, and one made
after the swap sets the mark again and wakes the task for the next. Written counts as offered, so a
stored checkpoint is replaced at most once per offer, and the one a replica was described stays in
the store while the replica fetches it.

Three owners ask for a write of a guest's newest save: the snapshot task, a replica's request for
the branch's checkpoint, and a handoff's capture. Each first takes the one write permit the branch's
state owns, and reads the newest save only once it holds it. The permit is an async mutex scoped to
that branch's state, never to a node. It goes with the save into the storage job, so a caller that
stops waiting neither frees the permit nor starts a second write beside the first, and a wait for it
ends with the job before it. The branch task never takes it. A branch therefore holds its newest
save and at most the one being written, and each save counts in the node's state memory for as long
as anything still reads it.

A reorderer branch publishes the rows it holds. Its task keeps them in one buffer for each output
route, and each buffer keeps an immutable journal of its batches, which a [state
read](#rows-a-branch-task-holds) uses as well. Taking a batch in, or releasing rows, only
sets the dirty mark. When the snapshot task asks, the branch task takes a journal copy at the end of
its event: a few pointers, whatever the branch holds, and nothing is encoded there. Every batch
reaches every route, and a route releases everything it holds at once, so what each route holds is
the end of what the fullest route holds. The publication therefore keeps one list of batches, each
with its rows, metadata, order keys, arrival sequence and received time, and for each route only how
many of the newest batches it holds and when its flush is due. It also carries the arrival sequence
the branch's next row takes, and the branch's incarnation. A branch that holds nothing publishes
that once, and then nothing until it holds a row again, so a reorderer whose routes release every
batch at once writes and sends nothing.

The snapshot task encodes the publication as two sealed containers, the rows and beside them their
order, behind a header and the route table. Rows that fit one snapshot section are encoded in
memory. More are sealed in bounded portions, into one staged file or straight into the chunks of the
state store while the staging area has no room, and published in segments, as a window's are. A
replica and a handoff read the copy from the owner's state store alone, never from
an encoding in memory, so a copy larger than a memory class still reaches them. A restored branch
opens both containers, builds its typed order keys from the second and frees it, and keeps the rows
in the columns of the first. A domain can start again at an earlier time than the copy was taken at.
A row received later than that then counts as received as the branch continues, and no route's flush
is due later than one armed at that moment, so rows of a later time never hold back the rows that
arrive behind them.

A planned operation refuses the rows it cuts to their sources, so no copy may bring such a row back:

- A branch that ends in a planned way, by a stop, a move, a change of the partition count or an
  alteration, publishes that it holds nothing. The snapshot task has stored that empty copy before
  the branch refuses its first row.
- A handoff's checkpoint publishes the empty copy, and the branch publishes nothing more while its
  unit is frozen. When the move is abandoned, the next publication holds the rows again. A request
  for one can reach the branch together with the end of the freeze, so the branch reads the freeze
  anew for each request.
- An evicted branch publishes the empty copy before its replication route retires, and a branch of a
  later lifetime of the key withdraws what an earlier one published.

An enforced stop is a disruption, so the branch leaves its last copy as it is and the rows of that
copy continue after `START`. The committed ending decides this, never which task ends first: a
branch also ends by itself, as soon as the stopped clock refuses to be read, and it then publishes
nothing either. The ending is installed before the clock stops, and it stays readable while the
domain is stopped, so a node that first learns of the stop after its report was committed decides
the same.

A copy can also be older than the partition's list of branches, because a node recovers the two
apart. A parametrized branch that a restore continued with rows therefore holds them back until its
unit has found the branch in that list, or until input reaches the branch, which proves the same.
The unit compares its branches with the list once its restore is complete and the list's owner [confirmed the list](#branch-processor-state), and from then on whenever the list changes and at its maintenance cadence. It confirms the branches the list names through a one-time signal of each branch, and ends the others with their rows. A unit that hands its branches over while one of them still waits compares them once more, so an order key that ends with the unit releases the rows of every branch the list names. The unit finds the waiting branches by walking the parts it holds in its partition's view, so nothing else is keyed by branch. [Held Rows When A Node Is Lost](./processors.md#held-rows-when-a-node-is-lost) describes the contract, and the [reorderer
state qualification
ledger](https://github.com/nervix-io/nervix/blob/main/tests/reorderer-state-qualification-ledger.md)
names the evidence for each guarantee.

A correlator publishes the records its branch holds. The journal each side keeps for an
[inspection](./state-inspection.md#concurrency) already gives an immutable view of them in constant
time, so a publication costs the branch task two such views and one pointer, however many records
wait, and a batch costs it the dirty mark alone. The snapshot task encodes the views on the bulk
executor. One frame holds a sealed container of rows for each side, the records' keys and arrival
times in the order they arrived, and the materialized values they observed, written once for the
records that share them. A copy above one snapshot section is sealed in pieces and published as a
segmented checkpoint, as a window's is. A replica's request first saves the newest generation and is
then answered from the store, so a copy of any size reaches a replica and no side holds it in memory
whole. A branch that holds no record publishes that once, so a recovery can tell it from a branch
whose copy is missing.

Its saved copies follow the rules of a reorderer's: which planned operations empty them, what a
frozen branch publishes, what an enforced stop leaves, and how a restored branch waits for its
partition's list through the same one-time signal. While it waits, neither a pair nor a timeout
action leaves the branch.

Every checkpoint writer sleeps until its next save, one snapshot interval after the previous one,
and wakes when this node installs the cluster parameters, the announcement of which it subscribes
to before it reads the interval, so a changed interval starts a fresh period and an unrelated
change never postpones a save. A [save on request](#saves-on-request) wakes it too, and leaves its
next scheduled save where it was. No writer wakes in between only to look at the interval.

`StateSnapshotTasks`, `CheckpointWriter` and `SnapshotCadence` also provide the task lifetime,
domain tracking, periodic cadence and final-write signal for Kafka domain offsets. Offsets keep
their own commit and start-coordination owner: their writer captures offsets directly and takes
the existing initialization guard for its final write. They do not pass through a branch
publication request or acquire a synthetic branch lifetime. A new periodically snapshotted branch
kind specializes the shared carrier with its codec and restore logic and joins the existing typed
composition and state routes. The state of a branch that begins is placed in the [owner
history](#checkpoint-replication) of the node's own run of the unit, never in the committed
owner's.

### Window and WASM state

A window and its aggregate accumulators belong to one branch task. The task mutates the live window
directly and publishes a complete immutable window generation for persistence, replication,
handoff, and restoration. Snapshot encoding reads that generation instead of holding the branch
runtime while it serializes.
The publication shares the retained input and aggregate-argument Arrow columns through row views.
The snapshot task seals those views as bounded Arrow sections on the bulk executor, while a
separate bounded typed section carries each group of histogram delayed removals. Encoding never
materializes a scalar-field copy of the retained payload. A window whose rows exceed one snapshot
section is sealed group by group, into one staged file or straight into the chunks of the state
store while the staging area has no room, and published as a segmented checkpoint under the state
store's installation barrier, as a materialized relay's periodic checkpoint is; the snapshot task
holds no lock while it seals, and only storage jobs hold the barrier. Restore opens the sections on
the bulk executor and
reuses their columns to rebuild exact accumulators and sketch panes.

Evicting a branch resets its retained window rows and aggregate structures before the
branch task's final publication, after the branch sent a result it [still
owes](#ownership-handoff-drain-before-freeze). The published generation is empty, so a later
appearance of the same branch key cannot inherit the evicted window or its sketch panes. After the
final checkpoint, the owner releases the evicted branch's in-memory publication. A branch that appears without a
restored lifecycle entry also publishes an empty initial window, even if a previous lifetime of its
key left a checkpoint behind. A processor task therefore installs every branch its lifecycle names
before it dequeues any input, and a restore that finds the bulk executor full waits for a place and
installs none of them until it has every branch built; see [Restoring Processor
Branches](./shutdown.md#restoring-processor-branches).
Stopping a branch for an ownership handoff follows the normal finalization path and publishes its
retained window instead.
Each window generation carries its copy kind. A branch that stops or hands over publishes a final
copy, once more even when the window has not changed since its last publication, and a running
branch publishes running copies stamped with the domain time of their publication. The snapshot
task persists a running copy on its interval, except the first after a final copy or the first of
a branch lifetime, which it persists as soon as it is published, so the stored copy does not
stay marked final while the window confirms rows it does not hold. A restore that continues any
branch from a running copy counts those branches and the oldest copy's domain time in
`WindowRecoveries`, never a branch key, and reports them once; see [Window Acknowledgements And
Recovery](./processors.md#window-acknowledgements-and-recovery).
The branch lifecycle and window checkpoint carry the same incarnation, assigned when the branch
appears. A restore whose incarnations differ begins with empty window state and marks it
for publication, so a delayed checkpoint from the preceding lifetime cannot restore its panes.

A WASM guest instance likewise belongs to one branch task. At the end of every guest callback that
succeeds the task asks the guest to save its computation state, publishes the returned buffer as the
branch's newest save, and releases the acknowledgements the callback held back. The branch runs its
next callback at once: the replicas and the disk receive the newest save afterwards, as
[Periodically snapshotted branch state](#periodically-snapshotted-branch-state) describes. A
recreated instance, a write, a guest-state description and a backup retain the published buffer
rather than copying it. Input buffered by the guest host and ACK tokens remain
execution state and are never included in a guest save. See
[WASM State And Recovery](./wasm-state.md#the-save) for the stages of a save.

An inspection read samples the newest save's revision, the persisted revision and each replica's
progress without taking the branch task's execution lane, and without offering or writing anything.
A save that failed is one flag beside the publication, which the next successful save clears; the
publication before it remains the restore source. An inspection carries no guest bytes.

Every branch save is addressed by the guest-state generation in the committed schedule. Forced
recovery publishes a new generation with the replacement schedule, so a late save, replica
installation, or recovered checkpoint from the generation it replaced cannot address current
state. The state store writes guest saves as ordinary blocking calls, on the runtime's blocking
threads; no async worker performs that storage operation synchronously.

A coordinated reset enters the selected branch task through its existing supervisor command lane.
That lane is the serialization point with input callbacks, timeout callbacks, branch eviction, and
task replacement. Preparation takes ownership of the selected task, reaches its stop boundary, and
keeps the handoff only until either pre-publication abort restores it or generation publication
makes it obsolete. Sibling branch tasks keep their own lanes and continue running. After
publication, the supervisor publishes each fresh guest's state as the first save of the new
generation, starts the branch's fresh task and drops the retained old one, and then accepts
completion. It waits for no replica and no write.

### Checkpoint replication

Every replicated runtime state owns its replication: the domain offsets of a Kafka ingestor, the
state of a deduplicator, window or WASM processor branch, the tensors of an inferencer branch, the
rows a reorderer branch holds, the records a correlator branch keeps waiting, a materialized relay,
an entity's branch-aggregated metrics, and the branch lifecycle of a branch-keyed entity. Which of
them a graph node keeps comes from the one declaration of each kind's state, which [What Each Graph
Node Keeps](control-plane.md#what-each-graph-node-keeps) describes. A state that declaration holds
without a replica, such as the messages that wait for a materialized record, has no replication, and
no task polls or offers it. On the node that owns
a placement, the replication records the highest revision each replica reported holding, and
offers the placement's newest checkpoint to the replicas that do not hold it
yet and take offers. On a replica, it carries the owner's offers to the task that keeps the
replica's copy current. It lives and ends with the state it replicates, so a branch's newest
publication or a Kafka offset commit offers its revision through the state it already holds, and no
checkpoint, commit, offer enters a node-wide announcement or progress map. State installation
publishes a resolved route containing the actual state handle and the unit's existing assignment
slot. Assignment, replica tasks, materialized publication and freeze state use domain, node and unit
keys; an owner swap retires only the moved unit's route and retained state. Frames select
that route from one immutable publication, never from the state, execution or identity registries.
An announcer retains its selected route for its whole lifetime and reads the current primary and
replica set from the assignment slot.

A reported checkpoint carries both its committed owner history and its local revision. The owner
history is ordered by the Raft log: a change of owner, a removed and recreated unit, or a newly
committed run of its owner starts a later history. A write that changes only replicas keeps the same
history. Replica progress is cleared when that history changes, and a late
acknowledgement from the old history cannot confirm a new one. The state key still names the same
placement. This lets an owner restore from its local save and publish a lower numbered checkpoint
without waiting for its old local counter to pass a replica's copy from the previous run.

The histories of two units say nothing about each other. A partition that a count change added has a
later history than the partitions that were there before, and so has one whose owner restarted later.
So when a partition takes a key's state over from another one, the copy changes to the history in
which the new partition forms its state. Under the history of the partition it left, the copy could
count as newer than everything the new partition saves of the key from then on. That partition's
store would refuse those saves, and its replicas would never fetch them, so the key's next move, a
restart or a failover would bring back the state it arrived with.

The copy keeps the number it was released with, unless the partition still stores a state of the key
with that number or a greater one in the same history. That is so when the key was there before and
began anew in the meantime. The partition's replicas can still store that earlier state, and inside
one history only the number tells them which of two is newer. The copy then takes the number after
the stored one. The partition's own node knows the greatest number that any of its replicas can have
in this history, because it stores each revision before it offers it. The registered [Kani
proof](./kani-proofs.md), `just test-kani taken-over-revision`, checks this rule for every history
and number.

The partition can still run an outdated branch of the key while the newer copy is on its way. It
[ends that branch](#several-copies-of-an-inherited-key) only once the copy has arrived, and the
branch can save until then and saves once more as it ends. The partition's node then compares the
copy with what it stores by now, and gives the copy the number after that one if it has to. It asks
the former partition nothing for that, because that one's server can be lost by now.

Taking a copy over changes the revision it is stored under and leaves its bytes as they are. An
inferencer's snapshot names the number its branch published it at. After such a move that number can
be smaller than the one the snapshot is stored under, and it is never greater. So a restore and a
backup refuse only a snapshot that names a greater number, and the branch goes on from the one it is
stored under. The same holds for every other kind of state that moves with its key and names its
number in its own bytes. A window names its number only to tie the parts of one copy together, and
the other kinds that move name none.

A node keeps two owner histories of each unit. One is the committed owner's, which assignments,
replicas and reads name. The other is the history in which the node's own run of the unit forms its
state, and everything the run saves is placed in it, a branch's state as well as the unit's
lifecycle, which lists its branches. While the node owns the unit, both are one handle, so whatever
the run holds and saves follows its owner into a later history. A node installs the histories of a
newly committed schedule before it stops the units that schedule gives to other nodes. From then on
the two differ, until the node runs the unit again: the committed owner's goes on, and the run stays
in its own. A schedule can also keep a unit that no node may run at the moment. Such a unit has no
committed owner's history, while the run that has not stopped yet still has its own. Only a dropped
unit has neither. A parametrizer partition's owner keeps the handle of its run beside its registry,
because the service of the partition epoch before still decides when the next epoch has begun. It
still saves too if the next owner is on another node.

A copy keeps the history its owner wrote it in, on every node that holds it. A replica stores a
relay's materialized rows under the history their owner described them with. Kafka domain offsets,
which it saves on its own cadence, it saves under the history of the copy it installed, not under
the committed owner's present one: the owner may have begun a later run while the replica still held
the earlier copy, and a failover compares the stored copies of several nodes by history first. Only
a state its node originates takes the placement's present history, and an owner that becomes a
replica saves what it still holds under the history it originated it in.

Every lifecycle is saved in one place, whichever task saves it: a unit's loop, an entry point, a
handover, a backup or a partition's owner. The save writes the store, then replaces the lifecycle
the node holds, then wakes the restores on this node that wait for one, and then offers it to the
replicas. A lifecycle of a later owner stays where it is, in the store and in memory. The save fails
then and wakes nobody, so the unit does not count its lifecycle as stored and settles no claim by
it. Within the history of the run, the lifecycle the run saves last is the one the node holds. Only
an entry point's is held by its number, as the store keeps it: its routes keep one lifecycle between
them and number their saves apart, so a save can come after a newer one. A partition's owner that
was replaced still tells its followers what it decided, because they run the schedule in which it is
the owner, but it settles no claimed key. A lifecycle that enters the node's memory reads its run's
history again afterwards, so one that is held just as a later history of the same owner begins ends
up in that history. The offers between two saves follow the same rule and store nothing.

A node that goes on owning a unit in a later history takes what replicates the unit there in a fixed
order: the unit's assignment, the history its placements carry, its routes, the lifecycle it holds,
and the offers of its other continuing states. An owner drops an offer made in another history than
the assignment names, so the assignment goes first. A route reads the history once more after its
publication, and a replication never goes back to an earlier history, so a route published at that
moment is not left behind. What the replicas confirmed belongs to the earlier history, and so does an
offer that was just starting. For every state whose identity continues into the later history, the
node offers its newest revision once again without arming a timer: `continue_held_lifecycles`
advances and re-offers branch lifecycles (whose catalog carries the branch-local states), while
`StateReplicationRouting::continue_checkpoint_lineages` calls `CheckpointReplication::continue_lineage`
for Kafka ingestor positions, materialized relay rows (excluding unoffered local-only forget saves)
and branch-aggregated metric totals (first advancing the metric placement's owner lineage via
`begin_owner_run`) and `Runtime::spawn_continuing_offers` drives the returned announcers in
canonical unit, state-kind and branch order. `continue_lineage` clears progress and earlier offers
under the placement's lock while keeping `newest` on record, so a waiting Kafka offset commit ends
once replicas confirm in the later history and a replica that says it is ready again after the
change is offered the newest copy; on a metric totals replica, a revision-only offer of a later
revision discards any older described checkpoint buffered before it so the replica fetches the later
history instead of the superseded copy. Any state whose identity ended (such as a schema change or
domain restart) or that starts anew in the later history (such as after a drop and recreate) uses
`CheckpointReplication::set_lineage`, which clears `newest` and never offers a revision of an
earlier state.

Within one history a number of a lifecycle belongs to one content. A replica takes no second copy of
a number it has. A [forced recovery](./shutdown.md#when-the-former-owner-is-gone) that finds two
copies of one number which differ trusts neither, and the unit would go on without any branch. So
whatever changes what a lifecycle says also gives it the next number. A branch that comes, leaves or
is active does that by itself. Four other things do it too, although no branch of the unit needs to
change for them:

- A change of the partition count [is named in the lifecycle](#claimed-keys-and-outdated-copies).
  The number goes on as the unit begins its part in the change and as it ends it, so a quiet unit
  stores and offers its lifecycle once more at each of the two.
- A unit starts from the lifecycle its node stored, and compares it with the one it would store now,
  byte by byte. They differ after a restart in another change of the count, and when a branch [lost
  the copy it was claimed with](#copies-a-key-left-behind).
- An alteration gives a unit's running branches to the unit's next task, where they count as active
  from then on. The same comparison finds that.
- A parametrizer partition can have two owners on one node for a moment. While the cluster switches
  to the next partition epoch, the owner of the epoch before decides for the nodes that have yet to
  switch, and the next one goes on from the same registry and counts on from the same number. Only
  the next one stores and offers the registry then. The other one tells its followers what it
  decides and settles no claim. The next one does not learn of these decisions. So a branch that
  begins at a node that has yet to switch, or that only records at such a node keep in use, can lose
  its state once that node switches, as [Branch Ownership
  32](https://app.clickup.com/t/1k5v1m79cyn) describes. If the switch fails, the node puts the former
  owner back, which stores its registry at once, under a number after every one that the other owner
  used.

Branch-aggregate byte capture keeps the narrow `lifecycle_call` expectation for scanning the
metrics inventory at an explicit snapshot boundary. Each placement retains one encoded snapshot
under its own blocking mutex. Capture reads the dirty revision first and chooses that revision's
bytes once; subsequent descriptors, streams and persistence reuse them, including elapsed metric
fields. Initial, replica and persisted recovery install the received bytes with their revision.
The guard serializes capture and installation, covers only that placement's snapshot work and
never crosses an await. Metric recording advances the dirty revision without taking this guard;
the next capture includes those measurements. The guard belongs to cold checkpoint work, not to
record or batch execution. The two interleaved-tenant window drain and relocation scenarios run
in both diagnostic selections and the stressed restore selection. State-route selection uses the
installed state handle and retained assignment slot.
Checkpoint synchronization sends the revision, length and digest through that route. Before the
replica opens the stream, it admits the receive window and one bounded storage buffer as Transfer
work. It writes the checkpoint in pieces and verifies the complete revision before installation.
A handoff destination follows the same sequence while its entity gate holds the source checkpoint.
Deloxide sees the existing state-store installation lock. Stream scheduling and async memory
admission are outside its observations.

A replica's progress only rises within one owner history. Acknowledgements travel independently, and
a replica acknowledges what it holds again whenever it is offered a checkpoint, whenever an owner
that missed an acknowledgement is back, and [where the owner may not know what it
holds](#what-a-replica-already-holds), so an acknowledgement of an older revision can arrive after a
newer one; it leaves the newer one in place. The registered [Kani proofs](./kani-proofs.md), `just
test-kani replica-progress`, check that bookkeeping for every sequence of up to four reports over
three replicas with full-width revisions: a report changes the progress exactly when it raises a
replica's highest revision or is its first, and the replicas counted as holding a requested
revision, and those still awaited, are exactly the selected ones whose highest report meets it or
does not. They cover the reports the ledger receives, not their arrival or the storage of the
checkpoints they name. Three operations wait for replicas: a Kafka offset commit, [a claimant
before it asks the former holder to forget a key](#a-forget-waits-for-the-claimants-replicas) when
the holder has no input waiting for that key, and
[that holder before it reports the forget settled](#confirming-a-forget). Each registers for the
next report before it reads the progress, so a report that lands between the read and the wait
still wakes it immediately. No record waits until a replica has a branch's state, and no save of
one does.

This node announces every state assignment it publishes to whoever follows a unit's owner or its
replicas, such as the task that waits for a unit's first replica, and each subscribes to those
announcements before it reads the assignment. The announcement belongs to the assignment itself
rather than to an installed execution revision, because a domain's stop and an unplaced revision
change assignments without installing one. A schedule a node installs publishes a new assignment for
each unit of a domain it changes, so a replica task that waits for this node's next schedule follows
its own unit's assignment.

Each replica of a placement has its own announcer, so an offer to one replica never waits for
another replica, for every kind of replicated state. At most one offer of a placement is on its
way to a replica at a time. An offer raises the revision on offer and starts an announcer for each
assigned, ready, lagging replica that does not already have one running; any replica whose
announcer is already running picks up the newest revision on its next step once the in-flight send
finishes. Each announcer offers a revision once unless its send ends undelivered (`TargetLeft`) or
a schedule/readiness renewal asks for it again, and ends in the same step that finds the replica
caught up, already offered the newest revision, refusing offers, unassigned, in an older owner
history, or with the replicated state gone, so a revision offered while it ends is either sent by
that step or starts the next announcer for that replica. Nothing offers a revision again on a
timer, and no send has a timeout: the dispatcher sends an offer until it is delivered or the
replica leaves, and a replica that cannot take an offer says so. When a send ends because
membership dropped the replica (`TargetLeft`), the same per-replica task waits once for membership
to list the replica as live again — however many copies the replica missed in the meantime — and
ends immediately when the schedule no longer names the replica, a later owner history begins, the
replicated state goes away, or the runtime stops. When the replica returns while still assigned,
the announcer offers the newest revision. An announcer whose task ends before finishing hands its
replica slot back and clears any undelivered in-flight offer to the next offer.

A branch-keyed entity's `BranchCheckpointsChanged` notifications follow the same per-replica rule
through `BranchOfferLedger` (`src/runtime/state_replication/branch_offers.rs`). Each
`(entity, replica)` pair keeps at most one in-flight offer and at most one `target_returned` wait:
repeated publications or renewals while a send or return-wait is active coalesce onto the newest
`(lifecycle_revision, catalog_generation)` instead of spawning extra tasks or stacking pending
sends, and the wait ends as soon as the replica returns, leaves the schedule, or the entity's
lifecycle ends.

An owner that installs a schedule offers its newest revision once more to each replica which that
schedule names and the one before did not. Such a replica may never have seen the schedule that left
it out. For it nothing changed then, so it goes on with the copy it had and asks for nothing, and
only the owner knows what it offered in between. An owner that runs anew or takes a unit over needs
no such offer, because it goes on in a later owner history and offers what it restored as the first
of it.

The way back is as reliable as the offer. `src/runtime/state_replication/replica_acknowledgement.rs`
delivers a replica's acknowledgements for every kind of state. It sends one until the owner takes
it. When membership drops the owner first, it waits until membership lists the owner as live again,
and then acknowledges the newest revision the replica holds. Membership wakes that wait. Without the
second send whatever waits for the replica could wait for good, because the owner offers a revision
once and may have no newer one to offer meanwhile. The replica task of a single state waits inside
its own loop, as only the owner can give it a newer copy. The task of a branch-keyed entity goes on
meanwhile: each of its acknowledgements waits in a task of its own that ends with the replica task.
No more of them wait than the copies the replica had installed when the owner left, because it
fetches nothing from an owner that is away. Being told to stop ends only the wait for the owner's
return. A send to an owner that is still a member runs to its end.

[Whether a replica takes offers](#whether-a-replica-takes-offers) is a protocol of its own.

A replica's requests to its owner are sent until the owner answers them: one that fails on the way
is sent again at once when a new connection to the owner exists, with no timer while none does, and
after the interconnect's shared back-off while the connection that carried the failure stays. The
transfer of a copy or of a list of branches belongs to the request that asked for it. When its
connection breaks after a part arrived, that part is dropped and the request is sent again the same
way, so a replica gets its copy without a new offer of the owner
([Sending A Request Again](interconnect.md#sending-a-request-again)). The owner leaving or its run
ending, and a failure no later send avoids, end the requests. A copy that arrives damaged or that
the replica's store does not take is reported. The replica of a single state then waits for the next
offer. The replica of a branch-keyed entity refuses the entity's offers from then on, for as long as
it runs and the owner stays in that history, so that it does not fetch one copy after another that it
cannot keep. A schedule that one of its branches waits for and a replica task that starts still have
it look at the owner's copies. But neither takes the refusal back, even when the replica can keep
what it fetches then. A sync that [waits for the copy](#copies-a-sync-follows) also has it fetched
again.

The owner of a node's metric totals saves and offers totals that changed at most once every
publication interval while the placement has replicas, and its offer describes the stored copy
whole, revision, length and digest, so the replica fetches it without describing it first. Metric
recording marks the totals changed with one load while they are marked already; the recording that
marks them wakes the writer.

The runtime's checkpoint announcement task owner cancels dispatch waits when it
closes after domain drain. It joins every cancelled task before withdrawing replication routes,
so shutdown releases the task's exact retained state without waiting for a remote dispatch to end.

The snapshot task of a deduplicator, window, stateful inferencer or WASM processor branch has the
runtime as its owner too, because it outlives its branch task: once that task is gone, stopped, or
ended at once by the limit of the node's termination, the snapshot task still writes what the branch
published last. Only an enforced stop has it end without that write, which leaves the last snapshot
as it was. The checkpoint writer of the state a scheduled node's placement keeps, a materialized
relay's records, a Kafka ingestor's domain offsets or a node's branch-aggregated state, has the same
owner, because it makes its last write only after every task that changes that state has ended. The
placement keeps a handle that holds the writer's task and a drop guard over a cancellation token:
the domain's stop drops the guard once those tasks have ended, a placement dropped without its stop
drops it as it goes, and either tells the writer to make its last write, while a reassignment that
replaces the placement's runtime aborts the task and disarms the guard. The owner also counts each
task for its domain. A domain's stop, once every task of its execution has ended and every
checkpoint writer has been told, waits for that domain's count to reach zero, so a write a branch
ended at once left behind and every checkpoint writer's last write finish before the stop completes,
and it waits for no other domain's tasks. A stopping runtime then closes the owner, which tells
every task still waiting for its branch or its placement to make that write, and joins every one of
them before it closes the announcement owner. Nothing is cancelled: these waits are what keep the
node's storage from being released under a write, so they last as long as the slowest of those
writes. The owner is a task tracker, a cancellation token and a concurrent map from each domain with
snapshot tasks to a tracker of its own, closed as it is created so that a wait returns as soon as it
counts nothing. A branch reaches the map once, when its task starts, and a placement once for each
checkpoint writer it starts, and each counts its task while it holds the domain's entry; a domain's
stop reads the entry, releases it before it waits, and removes it only while it counts nothing, so
it never removes a tracker a starting task joins. No lock is held across a wait.

The announcement, the progress and the announcer's handover change together under a short lock
that belongs to the one placement and is never held across an await. The placement's originator,
its one announcer and its replicas' acknowledgements are the only participants; unrelated
placements never share it. An acknowledgement or an announcement names its placement, and the node
that receives it uses the handle resolved when that state was installed. The assignment and the
placement must still name the same schema and guest-state generation. Cold replacement or teardown
ends the route before withdrawing it, so a retained route never attaches to its successor, including
when the successor has the same placement key. A frame already admitted through a borrowed state
may finish on that exact state. On a replica, announcements of a lifecycle or one of its branches
use the published entity lifecycle, which the entity's replica task retains. An announcement of an
entity a node holds no state for wakes nothing and creates no state.

The states and the lifecycle a node holds end with the identity they were kept under, together with
their routes, on an owner and on a replica alike. An application of a running domain's schedule ends
those of every identity it replaced as its last step, and a unit that leaves the schedule takes its
own with it. So a unit whose earlier identity returns registers a lifecycle, states and routes anew,
and its replicas are offered them; an entry that outlived its route would be found again and offered
to nobody. A swap withdraws the units its revision no longer names only once nothing of it can fail:
until then a restore finds their states, lifecycles and routes where they were.

A deduplicator's key, a reorderer's order and a stateful inferencer's model belong to the identity
too, and a swap replaces them in place. A node that only keeps the copy of such a unit then starts
the unit's replica task again. A new key or order gives the unit another lifecycle, which a task that
follows the previous one never asks for. A new model leaves the lifecycle as it is. The new task
reads the owner's whole catalog, so it finds the state such a model starts as well.

A replica installs the checkpoint of a parametrized branch only while the branch lifecycle it holds
names the branch. Unparametrized work has no branch key, and no partition decides that it exists, so
a replica installs its checkpoint before it holds any lifecycle. A forced recovery, though,
continues only the branches a surviving lifecycle names. An unparametrized processor offers its
lifecycle to its replicas as its one branch appears, rather than on its next lifecycle snapshot, so
that a promoted replica continues its work from the copy it holds even before the owner's first
lifecycle snapshot. Each lifecycle checkpoint a node holds is decoded once into the set of branches
it names, so installing a branch checkpoint looks its branch up in that set, through the lifecycle
handle the replica task retains, instead of copying and decoding the lifecycle each time. A
replica's copy of a branch checkpoint lives in its state store, written there chunk by chunk as it
arrives; holding it records only the newer revision in an immutable publication owned by the entity
lifecycle, and no payload stays in memory. Lifecycle pruning visits only that entity's passive
revisions without acquiring a registry shard. Catch-up steps and installation read the assignment
slot the lifecycle retains. Cold assignment cleanup also discards superseded passive revisions. Cold
promotion consumes the passive revision and reads the copy from the store under one
Data charge of its exact length; non-branch handoff snapshots keep their revision and
length in a cold recovery registry the same way.

The copy selection for a forced recovery is protected at the unit boundary. Before the first
lifecycle read, the destination and every other live source replica wait for all acknowledgements
already being sent for that unit. A source may remain a replica even when it cannot be the new
owner. A departed replica does not hold up recovery when another live node has the saved copy.
While the destination selects the lifecycle and its branches, later saves may be stored but
are not confirmed to the former owner. Discarding the preparation wakes those confirmations after
the staged record is durably removed; they report the newest saved revisions. Installing an
unrelated graph change that leaves the unit's own forced-recovery base fingerprint unchanged keeps
the pending hold active in memory and on disk; changing the unit itself releases an obsolete hold,
while installing the committed takeover durably removes the finished hold and suppresses
confirmations to the former owner for the replaced checkpoint history. A new leader discards an
unpublished predecessor's hold after its consensus barrier, but keeps a committed move's hold until
installation. Thus a later branch save cannot become a confirmed branch whose name is absent from
the prepared lifecycle.

#### What A Replica Already Holds

An owner can also wait for a report about a copy that the replica has had for long. A unit that
[took a key over](#a-forget-waits-for-the-claimants-replicas) does, and either server may have
started again since the replica reported the copy, so the owner does not know of that report. The
owner has nothing new to offer for a key without input, and a replica that is offered nothing would
say nothing. So a replica also says what it holds in these cases:

- **The copy of a branch's state**, when the owner marked the branch in its
  [catalog](#replica-catch-up) as one it waits for. The owner takes the mark back once it finds the
  branch with every replica. It looks once more after that, because the schedule may have replaced a
  replica meanwhile, and another wait for the branch may have asked the new one already.
- **The lifecycle of a branch-keyed entity**, in the first round of the replica's task, when the
  owner has none newer.
- **The rows of a materialized relay**, whenever the replica asks for newer ones and the owner has
  none, as its task does when it starts. A replica without a row says nothing.

### Whether a replica takes offers

A replica lets an offer go while it has not installed the schedule that names the offering node the
owner and itself a replica, and while it keeps no copy of the state yet. It answers that it is not
ready, and the owner offers it nothing more. Once it can take the offers it says that it is ready
again, and the owner offers it its newest revision. An owner starts with every replica ready, and a
replica that never refused says nothing.

An owner may be wrong about its replica in two ways, and they cost very different things. If it
thinks that the replica is ready, it makes an offer the replica lets go, and the replica answers
once more. If it thinks that the replica is not ready, it offers nothing, nobody notices, and losing
the owner then loses everything since the replica's last copy. So the protocol keeps one invariant:
no order of events leaves an owner with a refusal whose cause has gone. Wherever two events race, an
owner that ends up offering too much is right. A copy the replica could not keep is the one cause
that lasts: the refusal it leads to stands while the replica runs and its owner stays in one history.

**What the replica keeps.** `src/runtime/state_replication/replica_readiness.rs` keeps one note for
each owner whose offers it let go and each unit's state, never for a branch. Each owner has a note of
its own, because a former owner's last offer can arrive after the schedule named another one, and the
answer to it says nothing to the other. An offer the replica takes reaches the notes only when its
copy cannot be kept.

- **It looks twice.** A replica that cannot take an offer notes that and looks once more while it
  holds the note. An installation publishes the schedule or the copy first and looks at the notes
  afterwards, and so does a change of a unit's placement that fails and puts the earlier assignment
  back. So the second look sees what was installed, or the installation finds the note. When the
  second look finds that the replica takes the offers after all, the owner still has to make this one
  again, so the replica answers that it is ready again. The second look asks at least what the first
  one asked. If it asked less, the replica could let every offer go and answer each that it is ready,
  and the two nodes would go on like that without end.
- **It numbers its answers while it holds the note.** So the numbers of its answers to one owner rise
  in the order it gave them.
- **One task tells an owner.** It sends the newest answer until the owner heard it, and then the one
  that was noted meanwhile, if there is one. When membership drops the owner first, the task waits
  until membership lists the owner as live again and sends the newest answer then, as an
  acknowledgement does. A note goes only once its owner heard that the replica takes its offers
  again.
- **A refusal for good belongs to one history of the owner.** Once a branch's copy arrived damaged,
  or its store did not take one, the replica of a branch-keyed entity refuses every offer of the
  owner's present history for as long as it runs. (A write that fails is no such case on a server.
  It [ends the process](./shutdown.md#local-database-failures), and the next run starts without a
  refusal.) In a later history the owner makes every offer anew. Mostly that is a new owner or a new
  run of its node, which knows nothing of the refusal. But an owner that goes on owning the unit
  takes along what its replicas said. So every committed revision a node reads has it look at its
  refusals again, also where the placement stayed put. It takes back those of an earlier history than
  the revision names. A copy of the earlier history that arrives damaged only after that is not
  refused any more, because nobody would look at that refusal again. The replica reads the named
  history while it holds the note, so either it refuses nothing, or the look at the later history
  finds the refusal. A round of its replica task refuses once, however many copies of the round it
  could not keep.

The branch states of a branch-keyed entity share the readiness of the entity's branch lifecycle: a
replica is ready or not for the lifecycle, and the owner offers the entity's branch checkpoints only
to the replicas that take the lifecycle's offers. An offer of a branch's state that the replica's
schedule does not name is no reason to refuse. Either that state has ended, and nobody needs its copy
any more, or the replica's next schedule names it, and its replica task looks at the branch again
then ([Replica catch-up](#replica-catch-up)). A materialized relay's replica likewise answers for the
whole relay unit: a branch it holds no copy of yet is no reason to refuse, because the replica task
of that copy fetches the newest revision as it starts.

**What the owner records.** `crates/checkpoint-replication` keeps the newest answer of each replica.
Every answer names the run of the replica's node that gave it.

- **Within a run the higher number is the newer answer.** An answer can arrive twice, and an older
  one after a newer one, while two connections of the same run overlap.
- **Of two runs the one that arrives later is the newer one.** The interconnect lets the next run of
  a node in only once the connections of the run before have closed ([Cluster
  Interconnect](./interconnect.md#traffic-and-resource-isolation)). So everything one run said
  arrives before the first word of the next one. The runs themselves carry no order: a run is named
  by the clock of its start, and that clock can be set back.
- **A refusal ends with the run that made it.** A replica keeps its notes in memory only, so its next
  run knows nothing of them and would never take a refusal back. A refusal therefore counts only
  while the member list names the run that made it. And when the member list begins to name a run,
  the owner forgets what any other run of that node refused and offers the new run its newest copies.
  The first check reads the member list while it holds the placement's replication, and the second
  one takes the same lock after the list changed. So the owner finds the refusal to forget, or the
  refusal finds the new run in the list.
- **What another run said it takes stays on record.** It can be the next run, heard before the member
  list names it, and an older refusal of that run can still arrive.

One task follows the member list for a whole node and visits every replicated state when a run
begins (`src/runtime/state_replication/renewed_offers.rs`). Gossip can name a run, another one and
the first one again between two looks of that task. Each publication of the list has a number, and
the list keeps the number since which it names each run, so the task finds that a run was named
anew although the list looks as it did before (`src/cluster/live_runs.rs`).

An owner that goes on into a later history leaves what the replicas said in place. An older answer
can still arrive, and only the newest one on record tells it from a newer one. A replica that takes
offers in the later history says so itself.

None of this uses a timer. The notes are touched only when an offer is let go, when a copy cannot be
kept, when an answer was heard, and when a committed revision is read, a schedule is installed or
taken back, or a replica task starts. The registered [Kani proofs](./kani-proofs.md), `just
test-kani replica-readiness`, check the owner's record for every possible record and every
full-width run and number: the newest answer of a run stands whatever arrives late, and a run that
ended refuses nothing for the next one.

### Naming a new branch to its replicas

A branch's state reaches a replica only after a lifecycle names the branch, and a promoted replica
continues only the branches its lifecycles name: the registry of the branch's parametrizer partition
decides which branches live, and every unit removes the others with their state. So two owners name
a new branch to their replicas as it appears, rather than leaving it to their next lifecycle
snapshot: the owner of the processor unit whose branches publish state, with the unit's lifecycle,
and the owner of the parametrizer partition, with the partition's registry. Each offers its newest
lifecycle at once for the first branch that appears, and at most once every publication interval
after that: the branches that appear within an interval of an offer share the next one. A replica
therefore holds a new branch's state, and a registry that keeps the branch alive, within about one
publication interval of the branch's first change, and a failover loses no more of a new branch than
of an established one.

The unit's loop owns the unit's offers. The partition owner offers from a task of its own, which its
maintenance task starts and ends with itself. That task waits for the count of the branches the
partition's table has created, which the owner advances as it publishes each creation, a claimed
key's included, and takes the owner's lock only when an offer is due.

An owner stores each lifecycle before it offers it, as its lifecycle snapshot does, so a revision a
replica holds is never one the owner could reuse with other contents after a restart. An offer
carries the owner's whole lifecycle, which names every branch it holds, so its size, and that of the
write before it, grows with the owner's branches and not with how many appeared. That is why
branches share an offer: while branches keep appearing, an owner writes its lifecycle at most once
every publication interval. Each owner still saves its lifecycle on its own cadence as well, and an
offer that finds its newest lifecycle already saved does not write it again. A [save on
request](#saves-on-request) stores and offers the lifecycle at once, and counts as an offer. A
branch whose state a claim brought from another partition appears in its new unit the same way. So
do the branches that a processor's unit restores while its partition count changes, because the unit
[renews its lifecycle](#a-forget-waits-for-the-claimants-replicas) as it starts.

A processor unit that brings its branches back, after its node restarted, after it moved there or
after a failover promoted its node, stores and publishes the lifecycle it restored as soon as the
branches are installed, before it takes input. Branches that take no input leave the lifecycle
unchanged, so nothing else would publish it, and a replica assigned meanwhile would be told of no
branch, hold none of their states and continue empty once promoted. The publication costs the unit
one write and one offer, however many branches it has. A unit that takes over from its predecessor
on the same node finds the lifecycle published and does neither, unless a stop cut the predecessor
off [before it stored it](#saves-on-request). One that cannot store it runs its branches and
publishes the lifecycle with its next snapshot. So does a unit that may have given keys away and
starts from its store alone: the lifecycle there can lack a key that its replicas are not to hear of
[any sooner](#confirming-a-forget). An entry point and a partition need no such step: their node
holds no lifecycle in memory until they publish one, and answers a replica from its store until
then.

An owner that owes no offer holds no timer, so an established branch's input arms none. An owner
without a replica forms no lifecycle for its new branches and offers them once a state assignment
gives it its first replica. One task for the owner waits for that assignment and reports it through
a channel only the owner reads, because the unit's loop would otherwise register with the node's
one announcement channel for every batch it takes. The task registers for the next assignment
before it reads the current one, so it never misses the one that brings a replica. The Shuttle check
`shuttle_an_assignment_racing_the_wait_for_a_first_replica_is_never_missed` holds that order.

An unparametrized processor offers its lifecycle as its one branch is installed instead, as
described above, and its unit makes no offers of its own.

### Moving a parametrizer partition

A planned move, such as a node's drain, copies the registry of a parametrizer partition, and the
partition's next owner starts from that copy alone. The hold of a move keeps work from a moved unit
by closing the relays the unit reads. A parametrizer reads none, and entry points, processors and
other partitions on any node go on asking its owner. So the owner itself rests: from the copy to the
end of the move it places, claims, releases, forgets, expires and evicts no branch, and it records
no activity. The copy then names everything the owner decided, and a move that is given up leaves
the owner exactly as it was. The owner still brings its followers to its table and confirms the table
to them, because that decides nothing.

The rest begins with the copy. The copy takes the partition's
[turn to claim](#partition-transitions-and-key-claims) first and the owner's lock second, so it
names every decision made before it, one in progress and a claim under way included. In the same
step it marks the unit as copied in the freeze the hold put on it. The release of the hold lifts the
freeze and that mark with it, so the rest needs no end of its own, and a copy that is asked for
twice changes nothing. The freeze outlives the owner, so an owner that the node builds again during
the move rests as well.

Every decision locks the owner first and learns there whether the owner decides, rests, or was
replaced while the question waited. A claim learns it once, at the start of its turn: the owner is
neither copied nor replaced before the turn ends. An owner that was replaced decides nothing either,
because nobody would ask for its answer again. No move copies it, because it does not know what the
owner in its place decided.

A resting owner answers a question with `NotReady`, naming the unit that moves and the node that
runs it. Whoever asked keeps what it holds and asks again once the move ended:

- **An entry point** keeps the record that asks for a new branch, or whose activity it reports, with
  its acknowledgement, and the records behind it wait with it. That is the backpressure of a planned
  move. No record is refused, dropped or sent again. Records of keys the partition knows wait as
  well: the next owner counts a branch's idle time from the activity in the copy, and would end a
  branch in use if the old owner had gone on taking its activity. A route that ends with a change of
  its running domain waits the move out too, because such a change refuses nothing. That wait can
  outlast the move when the change was committed first and the node still applies it: the node
  installs the next owner only after that change, so the route goes on asking the former owner until
  that owner's node leaves the cluster. [Let a server finish dropping an ingestor after a partition
  moved meanwhile](https://app.clickup.com/t/1k5v1m797r2) closes this gap. A route that leaves with
  its domain asks once more, and if the owner still rests, the node's own branch table decides about
  the record.
- **A partition that claims a key** from a resting one is refused at once like everyone else, so it
  holds its turn to claim through no other partition's move, and two partitions that claim from each
  other can both be copied. A claim that a record asked for passes the refusal on and adds the name
  of its own node, and the entry point waits for that move. The question whether a partition [has
  got a key yet](#older-records-of-a-moved-key) is refused and passed on in the same way. A claim of
  the maintenance pass is tried again at the next pass, and so is the forget of a claimed key.
- **The owner's maintenance pass** looks at the owner again with its next tick. Until the move ends
  it begins no expiration scan, and one under way neither drains nor removes a branch. What the
  nodes said of draining branches meanwhile stays in the branches' counts, for the first scan after
  a move that was given up.

A processor unit goes on during the move. It asks the owner only for the partition's table, when its
own node's table does not name a branch, and a resting owner still answers that question.

A committed move and one that is given up end the wait in different ways, so an asker waits for
whichever comes first. A committed move gives the partition its next owner through a schedule. A
node that applies one first installs the next owner of every partition the schedule moves, in every
domain whose execution goes on. Only then does it change anything else, in any domain. Dropping an
entity, stopping one that is replaced or fencing a relay can each wait for a batch or a record that
waits for one of these owners. The node also changes its domains one after another, so a domain that
cannot take its change keeps those after it from theirs. When the rest of the change fails and the
node goes back to what it ran, the service stays: the committed schedule names that owner whatever
becomes of this attempt, and other nodes may have been told already what it decided.

A move that is given up changes no schedule, and only the nodes that take part in it hear that its
hold ended. The asker therefore also follows the node whose owner rests, which counts the holds it
releases ([Following Handoff Releases](./interconnect.md#following-handoff-releases)). When the
resting partition was asked for a key that another one claims, the asker follows the node of the
claiming partition as well, which counts the changes of its partition services. Only that node asks
for the key, and it can install the next owner later than the asker's node does. When the partition
count change ends there, it asks for the key no more, and counts that too. Either way it has to
reach the node whose owner rests, because every live node that runs graphs learns of a new branch
before its place is answered. So it is the one that tells the asker of the holds released there. The
asker itself needs a connection to the node it asked and to no other.

The asker begins to watch one of these after another: the services of its own node first, those of
the claiming node next, and the released holds last. It asks again after each, because the move can
have ended before the asker watched. Once it watches them all, it asks only after something changed.

To watch another node the asker needs that node's first answer. It waits for this answer only after
a question that was refused although it watched everything before. So the next question needs the
same node, and whatever sends that question elsewhere, such as the partition's next owner, ends the
wait. The wait therefore depends on no connection that the next question can do without. A question
that finds no connection to its node waits for one. When the connection breaks before the answer
arrives, the question fails, and the asker asks again at its retry cadence, whichever owner its node
names by then. When a node it follows has left the cluster, the asker takes the refusal like any
other: it reports it and asks again at that cadence.

A node that stops goes on installing the committed schedule and ending the holds of planned moves
until everything it runs rests, so what waits for a move on it goes on as it does on any node
([Saving What The Node Holds](shutdown.md#saving-what-the-node-holds)). A node cut off from the
cluster's majority learns of neither end of a move, so what waits there goes on once the node
reaches the majority again.

The Shuttle checks `shuttle_a_branch_placed_during_a_committed_move_is_known_to_the_next_owner` and
`shuttle_a_branch_placed_while_a_move_is_given_up_is_known_to_the_owner_that_stays` race two places,
one beside the copy and one after it, against the end of the move.
`shuttle_a_branch_placed_during_a_partition_count_switch_is_known_to_the_next_owner` and
`shuttle_a_branch_placed_while_a_partition_count_switch_is_rolled_back_is_known_to_the_former_owner`
do the same when a node builds a partition's next-epoch owner for a partition-count change and
either completes the switch on a late server or rolls back on the owner node.

### Switching a partition count across nodes

When a parametrizer changes its partition count (growing or shrinking, declared or topic-inherited),
each server installs the committed revision independently. As soon as a node builds a partition's
next-epoch owner (`install_scheduled_partition`), it snapshots the former owner's registry and sets
`has_successor = true` under the same owner lock. From that moment:

- **The former epoch's owner rests for placements and eviction** (`partition_owner_readiness`
  returns `OwnerReadiness::Rests`), refusing `place` and partition claims with the same resting
  refusal as a planned move, skipping TTL expiry and branch-limit eviction, and suppressing registry
  persistence (`RegistrySave::Superseded`). For activity reports (`Report`) on branches that already
  existed before the snapshot, it validates the branch, drops its lock, and forwards the activity
  update to its retained local `successor` before answering (while a planned-move freeze continues
  to rest reports as well).
- **A late-switching server's local in-place swap carries waiting batches** (`RouteStop::ReplaceInPlace`).
  Stopping an ingestor or reingestor unit that remains scheduled locally wakes any open
  `OwnerQuestion` on a resting owner, flushes already-admitted route buffers, and queues waiting
  batches in FIFO order under the route's `(domain, owner, root_relay)` key (not keyed by branch).
  Abandoned confirmed broker batches (`TrackerRelease::AfterConfirmation` whose connector dropped
  its completion on shutdown) are discarded so broker redelivery does not duplicate them; `MODE NO
  ACK`, live `MODE ACK`, and reingestor batches are drained first by the replacement route under the
  new epoch.
- **Rollback restores the former owner.** If building the next owner fails or schedule installation
  rolls back (`restore_parametrizer_partition_services`), `has_successor` is cleared and
  `HandoffRelease::HoldEnded` wakes waiting callers so the former owner resumes with everything it
  had decided.
- **The next-epoch owner defers TTL expiry until cluster activation.** Each successor built across
  an epoch change sets `awaiting_activation = true`. Its maintenance loop skips `expire()` until
  cluster activation (`retire_previous_parametrizer_partitions(None)`) clears `awaiting_activation`
  and records an `activation_floor` timestamp, protecting retained branches for one full TTL window
  after activation so activity carried across a late server's swap arrives and refreshes them first.

`shuttle_a_stop_ends_a_routes_wait_for_a_planned_move` races the end of a route against its wait for
a move. The owner tests beside them hold the registry to the copy for each decision named above.
They also pass a batch through a processor unit during the move, and install a partition's next
owner while the change of its own domain, or of another one, still waits or fails. A key that has to
be claimed from the moving partition goes to that owner in these tests too, also when its record
waits on another node than the claiming partition's, one that cannot reach the node the partition
leaves. While the next owner gives no
answer to such a claim, the claiming node finishes the change all the same, or puts back what it
changed when the change fails. A key asks again as soon as its own node, or the claiming
partition's, has other services, although the node that the partition left cannot be reached any
more. It also asks again once the claiming partition left the count change, although the move goes
on. `tests/features/cluster/parametrizer_partition_move.feature` drains a node while new and known
keys arrive, stops the drained node, and stops the leader that drains it.

### Replica catch-up

A replica keeps each branch-keyed entity it replicates current through one replica task: the
entity's branch lifecycle and, for a deduplicator, window, reorderer or WASM processor or an
inferencer that declares state, the state of every branch. The task retains the entity's lifecycle
handle and alone owns what it learned: the owner's
catalog as far as it read it, the revision this node holds of the state each branch it looked at
had, and the branches it still has to fetch or acknowledge. Nothing else reads or changes that
record, so it takes no lock.

The owner keeps, with each entity's lifecycle, a catalog of the newest replicable revision of every
branch state it owns. A branch state registers when it is created, records every revision it offers
its replicas, each generation a deduplicator, window, inferencer or reorderer branch publishes and
each guest save the snapshot task offers, and leaves the catalog when it goes away. The state of a
WASM branch stays registered on its owner after the branch was evicted, because its key continues
from it there. A branch state that another one of the same branch replaced neither changes nor
removes its successor's entry. The catalog is one immutable value that each change replaces by a
read-copy-update, so recording a revision never waits for a reader and a reader never waits for a
branch. Every change is numbered, and a replica asks for the changes after the cursor its previous
read returned. A cursor of another catalog, a cursor older than the oldest removal the catalog kept,
or no cursor at all restarts the listing from the catalog's beginning. A listing is paged within the
replication frame budget, accounting for both entry layout and variable branch keys while preserving
ordered cursor progress.

An entry also says whether the owner waits until its replicas have the branch, as it does for one
[it took over from another partition](#a-forget-waits-for-the-claimants-replicas). A replica that
reads such an entry acknowledges the checkpoint even when it held it already, and as soon as its
lifecycle names the branch if that comes later. Setting the mark lists the entry again, so a replica
that has read it before learns of the wait. Taking the mark back lists nothing, since no replica has
to hear of that. When another state of the branch replaces the one the owner waited for, the entry
loses the mark, and the wait sets it again.

The catalog and each announcement include the owner's committed history beside the local revision. A
later history wins even when its local revision is lower. When the same owner continues through a
new committed placement, it reannounces the unit's lifecycle and idle branches in the new history so
replicas revisit them without waiting for another input. A former owner's stored copies, the
lifecycle it saved last among them, retain its earlier history when it rejoins as a replica;
catch-up replaces them with the current owner's.

A round runs when the task starts, when the owner offers a checkpoint or what changed among the
entity's branches, and when a sync finds this node's [copy](#copies-a-sync-follows) behind. It
synchronizes the lifecycle, reads the catalog's changes, and looks only at the branches that changed
or that the owner waits for, that the lifecycle names for the first time, that the owner announced,
or whose earlier step failed. It takes those branches in the order of their keys, unparametrized
work first, so its requests never follow the order of a hash map, which every process draws anew. A
request of the round whose connection breaks, a copy that has arrived in part included, is sent
again once a connection to the owner can carry it. One whose owner leaves the live set waits for the
owner's return, which membership announces, and is sent again too. So the round still reaches
everything the owner holds, and an owner that gets no more input, and so offers nothing more, still
gets its replica. The task's stop ends the wait for the owner's return and with it the round. The
scenario `A replica's copy whose link broke on the way is fetched again when the link returns` and
the external chaos scenario [interrupted-copy](./cluster-chaos.md#interrupted-copy) break the first
copies of a state on their way and then lose its owner.

A round reads at most as many pages of the catalog as the node's
[`--state-replica-catch-up-pages-per-pass`](./node-settings.md) says. The owner offers only what
changes later, so when a round leaves more to read, the next one follows at once and goes on where
that one stopped. In between, the task looks for its stop, for a newer offer and for a schedule that
a branch waits for; an offer whose cursor reaches no further than the page just read does not hide
the unread pages that follow it. So a replica copies every branch of an entity without input,
however many there are. The scenario `A replacement replica copies every branch of a quiet
deduplicator at one catalog page per pass` and the external chaos scenario
[long-catalog](./cluster-chaos.md#long-catalog) replace the replica of a quiet, multi-page
deduplicator at one page per pass and then lose its owner.

Each node installs a schedule on its own, so an owner can start the state of a reset while a replica's
node is still busy with an earlier schedule, or is cut off. The replica can therefore read of that
state in the catalog before its node installs the schedule that names it. It copies only states its
schedule names, and the owner has nothing more to offer for a branch that gets no further input, so
the branch waits in the task's record for the next schedule this node installs, which starts a round
as well. A branch waits in the same way when this node installs another schedule while the round
fetches its checkpoint. An entity swap that fails, for example, puts the preceding schedule back, and
the node refuses the checkpoint. The swap is repeated, and its schedule names the state again.

The task sees such a schedule by the assignment it publishes for the task's unit. It looks at that
assignment before each round, so a schedule installed while a round runs starts the next one.
`shuttle_a_schedule_racing_a_replicas_round_is_never_missed` checks this for the wait and the task's
record, and `a_schedule_installed_while_a_round_runs_starts_the_next_one` for the task itself.
Without a waiting branch no schedule starts a round.

The owner offers what changed among an entity's branches through one task for the entity, woken by
every change of its catalog and by each save of a lifecycle that [a forget which settles a
claim](#confirming-a-forget) waits for. It offers each replica that takes the entity's offers the
newest lifecycle revision for the replicas and how far the catalog reached, at most once every
publication interval, and only when one of the two is new since the last offer that a replica took.
An entity whose branches do not change holds no timer. The task starts with the first branch that
publishes state on the node. A unit that restarted after its last key had moved away runs no branch,
so its task starts with the first save that wakes it.

A round that such an offer alone starts asks the owner for the lifecycle only when this replica
holds an older one, and reads the catalog only when its cursor is behind the one offered, so an
offer of nothing new costs one message. A round that a sync wants asks for both whatever was
offered, because an offer made before the owner saved for the sync can arrive together with it and
names nothing of what was saved. The replica's task reads what this node holds of a branch's state
once, from its own copy, and keeps that current itself. A reset starts a new state of the branch,
whose revisions begin again at one. The task has recorded nothing of that state yet, so it reads
this node's copy of it first, and never takes a revision of the ended state for one of the new
state. A round in which no branch changed therefore sends two requests to the owner, reaches no
shared map for any branch on either node, and does no work per branch, however many branches the
entity has. The branches that changed are fetched and installed at most 16 at a time.

The owner's announcements of the entity's lifecycle and branch checkpoints are left with the
entity's lifecycle handle on the replica, the newest one of each, under a short lock that belongs to
that one entity and is never held across an await, and each wakes the task. The task takes them all
at the start of its next round, so an announcement that lands while a round runs is taken by the
next one, and one of a revision the replica already holds is acknowledged again.

### Saves on request

A [`SYNC`](domains-and-time.md#saving-a-domain-on-request) has the owner of a unit save what the
unit holds now, rather than at its next snapshot. No other writer takes part: whoever saves a part
of the unit's state on a schedule saves it on request too, as the next snapshot would have:

- the checkpoint writer of a state the unit keeps once, such as a relay's materialized rows;
- the snapshot task of each branch, which has the branch publish what it changed and saves that;
- the keeper of the unit's branch list, which is the loop of a processor's unit, the supervisor of
  an unparametrized entry point or the task that offers a partition's registry.

A WASM branch publishes every save of its guest by itself, but the rows of a callback leave before
the guest saves what the callback changed. Someone who has seen such rows can therefore ask while no
save holds that change yet. The snapshot task first saves the newest save there is, and then asks
the branch, which answers between two callbacks. If a callback ran meanwhile, the task saves once
more. A long callback thus holds up the sync, and none of the saves the guest made before it.

A suspended ingestor runs no supervisor, so the sync itself saves its branch list as it was left.

The keeper of a branch list saves it when its number has changed since the last save or offer. The
two differ for a processor without a parametrizer, which tells its replicas of its one branch as the
branch begins, [before it stores the list that names
it](#naming-a-new-branch-to-its-replicas). An enforced stop can cut the processor off in between,
and the next start goes on with the list that the node still has in memory. That start therefore
asks the store whether it holds the list, and stores it if it does not. Nothing changes the list
afterwards, so no later save would.

A save on request is a regular save that comes early, so it offers the replicas what it stored. They
hear with it of the keys the unit [forgot](#confirming-a-forget) as well, which a save made only to
confirm a forget keeps from them.

`SaveRequests` in `nervix-checkpoint-replication` carries a request to its writers. The writers that
share one form a group: the one writer of a state or of a list, or the snapshot tasks of every
branch that a processor's unit runs.

- A writer joins its group for as long as it runs and owes no save that was asked for before it
  joined. A branch's writer joins before the branch takes input.
- An ask counts the writers that are in the group at that moment and never names them, so a unit
  that runs a million branches keeps one number for them. Everything that changed before the ask is
  in what these writers save.
- The writers wake once somebody waits for the answer. Each saves once and answers every save asked
  for before it began, so statements that ask at the same time share one write.
- A writer that ends after a last write which holds all it had changed answers with that write. One
  that ends otherwise, as the writer of a branch that was cut off in the middle of an event does,
  leaves the save interrupted, and whoever asked looks the unit up again, because the writer's
  successor holds what was not saved. So does an entry point that ends with the
  branch list it restored and never changed: the store holds that list, but no replica was offered
  it in this run, and the successor offers it.
- Dropping an asked save withdraws it, and a writer that has not begun to save for it does not.
- Only what this node's own run of the unit saved counts. When another node owns the unit by now and
  this node already keeps that owner's branch list, the later list stays, the run's own list is not
  saved, and whoever asked looks the unit up again.

The loop of a processor's unit takes the request as a command. It saves the branch list and asks the
writers of its branches in one step, so it asks the writers of exactly the branches that the saved
list names, and of those that are ending. It does so once it has restored its branches and while no
WASM reset changes them, as it takes its snapshots.

The group's lock belongs to that one placement or unit, covers one change of its open saves and
never crosses an await. While nobody asks, a request costs a writer one more event in the wait it
holds anyway. No batch and no publication reads the group.

### How a sync follows a unit

The owner answers for a unit only while the state assignment it published and the execution it
installed both say that it runs the unit under the history the sync names, and its run has followed
the unit into that history. While a schedule is applied, one of these is ahead of the others, and
the unit's tasks do not belong to what the sync asks about yet. Whoever follows a unit, on its owner
or on a replica, therefore subscribes to everything that can change this before it looks the unit
up: the installed revisions of the domain, or every revision the node applies while it does not know
the domain yet, the state assignments the node publishes, and the starts of ingestors, which come
after the installation of their plans. A change between the look and the wait ends the wait at once.

A graph node that runs on every server, such as the ingestor of an HTTP endpoint, has no single
owner, and each server keeps a part of its own. The schedule still commits one history for its unit,
the one of the first live server by name. When that server restarts, the history goes on, while the
other servers stay in the one they started their parts in. So a sync names no history for such a
part. The server answers while it runs the unit as one of all servers, and the leader counts the part
as lost once that server's own run ended.

A unit that a [planned move holds frozen](#ownership-handoff-drain-before-freeze) answers only once
the freeze ended. A branch of a reorderer publishes a copy without rows as it hands over, because
the move cuts the rows it holds once the move is committed. If the move is given up instead, the
branch goes on with those rows, and a save made meanwhile holds none of them. The owner therefore
subscribes to the unit's freeze beside the changes above. The freeze counts the moves that have
begun to freeze the unit, in the same publication, so a save during which one began is made again,
even if that move is over by the time the save ends. A move that is given up while branches hand
over to it leaves the unit frozen [until they are done](#ownership-handoff-drain-before-freeze), so
no copy without rows follows a save that the owner counted.

What the owner saved stands for the unit for as long as the unit goes on from it: while the unit
keeps its history, the identity of its stored state, the kinds of state it keeps and, for the states
of branches, the catalog that numbers them, and until a planned move begins to freeze it. A schedule
change that replaces the unit's tasks or its replicas alone asks for no new save, and the owner asks
the replicas the schedule names from then on. After any other change the owner saves again. A save
that fails counts only while the unit still stands as it did when it was asked. Otherwise the failure
belongs to a unit that is gone, and the owner looks again.

### Copies a sync follows

A replica that is asked for its copy of a unit compares what it stores with the marks of the owner's
save. The mark of a branch list is the one the owner tells its replicas of. A later one that it has
saved for its own node alone, to confirm a forget, is not, since a replica that asks does not get it
before the owner's next regular save. Of each state the unit keeps once, the replica reads the
revision it stores. A copy it holds only in memory, as it does Kafka offsets until its next
snapshot, it has stored first, by a save on request. For the states of the branches it reads what
the last round of the entity's [replica task](#replica-catch-up) recorded: which branch list the
round followed, how far it read the owner's catalog, and how many branches of that list the replica
does not hold at their newest state. The copy is complete when none is lacking and both the list and
the catalog's cursor are at least as new as the marks. The list matters because an older one does
not name the branches the owner created since.

The owner's catalog lists the state of a branch from the moment the branch begins, at revision zero.
Most states have a copy from then on. A WASM guest has none until its first save, for example after a
reset or while a filter has let no row through to it, and the owner answers a replica that asks for
it with nothing. The replica then lacks nothing of that branch, until the catalog lists the first
save. An answer with nothing for any later revision still counts as lacking.

A round records this only while a sync follows the unit. Counting the branches that are lacking
visits every branch the task knows, and a round in which no branch changed must do no work per
branch. While nobody follows, a round only reads that there is no follower. Nothing is lost by that:
the follower subscribes to the rounds first, compares, and then wakes the tasks, so a full round
always comes after its subscription.

While the copy is behind, the follower wakes the unit's replica tasks, as an offer of the owner
does, and has the task of the branches ask for the owner's newest list and catalog whatever the
owner offered last. It looks again after each round one of them finishes. While rounds bring
something, the next follows at once. A round that brought nothing failed, and nothing announces when
it would succeed, so it is repeated after `OWNERSHIP_HANDOFF_POLL_INTERVAL`, the pause after which a
node asks another one again. How seldom owners offer new states has no part in it. The follower
holds that timer only while it owes such a retry. A round has not failed while it [waits for its
owner's return or for a new connection to it](#replica-catch-up). The follower depends on no offer
of the owner. A replica that [declines](#checkpoint-replication) the offers of a placement has its
tasks ask the owner all the same: an offer that came before the replica was ready for it, one of a
former owner, and a copy that arrived damaged all have it decline, and nothing may have it take
offers again while the sync waits.

Once the copy is complete, the follower ends its subscription to the rounds and, for a durable
level, forces the store to disk once. The copy stays complete for as long as the node keeps it,
since a replica never exchanges a state for an older one. When a schedule replaces the unit's
replica tasks or moves the copy elsewhere, the follower looks the unit up again and announces what
it finds.

### Relay branch parts

A relay decides no branch's lifetime. The parametrizer partition keeps the one registry of its
branches, their activity order, TTL and limit, and publishes its decisions as the branch table,
which the relay follows like every other unit of the partition (see [Branch-Owned
Runtime](branch-owned-runtime.md)). A relay reports no activity: only an entry point's accepted
record refreshes a branch.

The relay's part of a branch holds everything the relay keeps for that branch on one node:

- the branch's places, as many as the relay's `CAPACITY`, and the line of senders that wait for one;
- the batches its readers have not taken, in the one order all of them see;
- the batches for readers on other nodes, of which one is on its way to each node at a time;
- the channel to the relay's owner, when another node owns the unit;
- the branch's metric series, on the owner.

An unparametrized relay has the same part once. Nothing on the node lists these parts: each lies in
its branch's container, and whoever has to visit all parts of one relay goes through the partition's
view.

A part is made by the first sender, delivery or reading task that binds to the branch, for the
lifetime the binding names. A binding that finds the part reads the table's immutable view and takes
the short lock of the branch's container. One that has to make the part also takes the partition's
own lock, so that no part enters a container that is leaving the view. Neither waits for the
network. A batch without a known lifetime, such as an error record of a branch that ends, takes the
lifetime this node knows, which is the decided one or else the last one something here still belongs
to. When nothing of the branch is left, the batch goes through one part that the unit keeps for all
such batches, so it is still delivered.

The container tells the part what the partition decided about the branch. Once the branch drains or
is gone, the part still takes what its bound senders bring and hands it to its readers, and it
leaves the container with its last use. A key can begin its next lifetime while batches of the
earlier one are still on this node, and it keeps its order: a delivery of the new part to another
node waits for the earlier part's batches of the same key to that node, and nothing else waits.
Changing the relay's capacity goes over the parts once and applies in place. A part that holds more
batches than the new capacity keeps them, and takes the next one once it has room.

The branch table is also the relay's presence. `DESCRIBE RELAY ... WHERE` and the materialized
visibility of an unplaced graph read whether the partition's table on the node holds the key,
draining or not, and the console lists the branches of the units the node owns from the same
table. A read of the relay's records walks it in the order of its keys ([State table
reads](#finding-the-branches)). None of them keeps a copy of it.

A partition's service announces every decision. Apart from that it announces whatever can end a branch: a removal, a drain, a whole table, or a newer service in its place. A unit whose parts lie in the view waits for every decision. It compares the view it followed last with the current one, which visits only what changed. Two tasks keep something for each branch outside the view, and visit all of it when they look: an entry point's supervisor visits its routes' branches, and a materialized relay's state task its rows. They wait only for what can end a branch, because a look at everything for each created branch would make admitting many keys quadratic. Both follow the service installed on the node. They move on as soon as another one takes its place, even while a relay's unit still holds the replaced one.

A materialized relay's state task keeps no registry of its own either. When a branch may have ended, it walks the rows it holds and deletes the row of every key of its unit whose branch the table no longer holds, while a row it holds for another unit's key during a partition transition stays with its moves. Before it writes the first row of a key, it asks the partition whether the branch exists, reading the table again from the partition's owner when its node's view does not hold the key yet, so a value is never lost because a decision had not reached the node; a batch of a removed branch writes no row, and an owner nobody can reach keeps the batch. A frozen unit deletes nothing while its ownership hands off and follows the changes once the freeze ends. A task that starts with rows of branches has the partition's owner [confirm the table](#branch-processor-state) first, deletes nothing until then, and walks its rows once with the confirmed table. After that, restored rows stay until the partition removes their branches.

Once the partition count has changed, the task goes by the table of its own partition alone. It has
the owner confirm that table and walks its rows with it once more. Branches may have ended while the
owner of another partition had yet to answer, and nothing announces them again. On the owner's own
node there is nobody to ask, so the task walks its rows right away.

The task also takes rows whose branch no table on its node names: a batch writes one while nobody
can reach the owner, or the task claims one from another unit. The branch may have begun while the
node was out of the owner's reach, so the tables say as little about it as about a restored one. The
task notes on such a row that it waits for the task's next confirmation, and asks for that once its
last question is settled. One question covers every row noted until then, and the other rows go on
following the table meanwhile. The note ends once a table names the branch. A row whose branch no
table names after that confirmation goes like any other. The task settles which rows the tables may
decide about before it reads any of them. An owner's answer can bring a table that names a branch
which the one before lacked, and it says nothing about the one before.

### What a branch has in motion

A branch's `TTL` counts from the moment it is drained ([TTL](relay.md#ttl)), and only the nodes that
hold its messages know when that is. Each of them counts, and the partition's owner asks.

**The count.** A node keeps one count for each incarnation of a branch, in the branch's entry of its
view of the partition's table. It says how many holds of the branch the node has, split into those
of what the branch accepted and those of what it made by itself, how many it has ever taken, and
when the last accepted one ended. A hold travels with the messages it stands for and ends when its
last clone is dropped, so an early return, a cancelled wait or a task that ends lets go like an
ordinary hand-over does.

- A batch carries one hold for its branch, so a batch costs one, whatever its number of rows. A
  clone of the batch clones a reference.
- A row outside a batch, as in a collector, in a reorderer or parked on `REQUIRED WAIT`, carries its
  hold with its acknowledgement.
- What a branch makes of a message it counts, a window's result or an error record included, takes a
  hold of its own before the message's hold ends.
- A row a reorderer [continues with](processors.md#held-rows-when-a-node-is-lost) from its last copy
  takes a hold when the branch is restored. It counts as accepted, because the copy does not say
  which rows the branch's own generator made.
- When an attached reingestor passes a message on, the hold moves into the message's acknowledgement
  share. It ends when the answer has come back, from another node as well. The owner of the relay
  the message went to answers for it only once the relay's blocking sessions have it too. The owner
  does not keep a hold of its own node that long: once every runtime consumer has the message, only
  they keep it.
- A sending node keeps its hold until the receiving node has admitted the batch, which it does only
  after it counted the batch itself. From then on the receiving node counts alone, the answers it
  gives included: each takes a hold when the row is answered and ends it when the sending node has
  the answer, or has left the cluster. So an answer on its way between two nodes keeps the branch
  alive. The sending node counts nothing for want of an answer. A relay's owner can keep a row
  unanswered for as long as a blocking session reads nothing, and that does not keep the row's
  branch alive.
- A detached consumer gets its rows without acknowledgements. A detached processor of the branch
  goes on counting them, and a detached emitter or reingestor lets the hold go once it has the
  batch. A session's copy of a batch carries none.
- While only sessions read a relay, a batch in the relay owner's buffer carries no hold either. Its
  source still gets the answer once the owner has handed the batch on, not before. A change can give
  the relay a consumer meanwhile, and then the owner takes a hold for the batch again as it hands it
  on.

So a message in motion is counted somewhere at every moment.

**One count for several tables.** More than one table on a node can name a branch. While a key
moves, the partition it leaves and the one that takes it over both can. So can a partition's next
epoch, which a node prepares beside the current one until the cluster has activated it. The branch
still has one count on the node: each view finds the one that another view has. The count keeps what
each table says apart. The branch takes input while one of them says that it lives. It drains once
none does and one says that it drains. It is over once no table that decides about it names it. A
partition that released the branch decides nothing about it any more. Nor does a view that the node
gave up because the partition has another owner or its epoch is retired. So a late decision of the
partition the key left changes nothing. And a branch that the current epoch created after the next
one began, with a copy of its registry, lives until the current one is retired.

**Finding the count.** Only two places look for it: an entry point as it resolves a batch's key, and
a node that takes in a batch from another node as it decodes the key the batch came with. Each reads
two immutable publications, the node's table of [installed partitions](#publication-boundaries) and
the partition's view. A batch between nodes names the partition it is addressed to and its branch's
incarnation, so the receiving node does not work out where the key belongs. From there on the batch
carries its hold.

**Rows ahead of the table.** A batch can come from another node before the decision that creates its
branch, or after the one that removes it, and the receiving node's view does not name the
incarnation then. A partition numbers a branch by the revision of its table that creates it, and its
owner tells every follower it reaches of a branch before anything of the branch is sent. So once the
table has come as far as the number, the branch is over, as long as the owner reaches this node. The
batch goes on without a hold then, and the processors ask the partition about its key. Otherwise the
node reads the owner's table first. If the owner cannot be reached, the batch counts ahead of the
table: the view keeps the count beside what the table says about the key, and the table that names
the branch takes the count over. Only the owner knows whether such a branch still exists, so a
processor takes the batch once the partition has named the branch, and not before. While the
partition count changes, the key can still lie in another partition, which numbers its branches by
its own table. What a table lacks says nothing then, and the owner is asked.

A branch's own parts keep the handle they took when they were created. A part that is restored
before the table that names its branch counts ahead of the table in the same way. A part whose branch
the table has passed starts nothing before its unit ends it. That table can be outdated without the
node knowing, so the view keeps the part's count as well. If the owner's present table names the
branch after all, the part goes on with that count. A domain that starts creates the parts it
restores before it publishes its schedule, so they find the partition of their key among the
installed ones, each of which says how its parametrizer divides the keys.

A count hears a decision just before the view that carries it is stored. So an entry point can find
a branch in the view whose count takes nothing new any more. It then waits for that one synchronous
update and reads the view once more, because the key can have its next branch there already. It asks
the owner for a place only when the key has no living branch.

**How a branch ended.** Once no table on the node decides about a branch, its count also says how
the branch ended (`BranchWork::end`). A single change removes a branch only by the partition's
decision. A complete table leaves out what the partition removed and what it lost, and the [start of
its owner's run](interconnect.md#parametrizer-partition-decisions) tells the two apart:

- The run is the one whose table the view had before. Then the partition removed the branch.
- The run is another one, and it went on from a revision of the registry that is lower than the
  branch's number. That registry never knew the branch, so the branch is lost.
- The run is another one, and that revision is as high as the branch's number or higher. The
  registry knew the branch and no longer had it, so the partition had removed it before.

A branch that was draining already, or that its partition had given away, was leaving by the
partition's decision in each case. The first table that ends a branch settles this, and a later one
changes nothing. The counts hear it before the view is stored. So a unit that no longer finds its
branch in the view also finds how it ended, in the count its own part took when it was created. That
holds as well when a batch of the key's next branch replaces the part before the unit has compared
its branches (`ProcessorParts::has_lost`).

A unit that restored a branch from a copy can hold one that no table has named on this node. Its
count then says that nobody told how it ended, and the unit asks the view
(`BranchTableView::began_without`). The branch is lost if its number is higher than the run's
revision and it was active last before the run began. The number alone would not do here, because
the run also numbers its own branches from that revision on.

**The lock.** The count is guarded by one short synchronous lock per branch incarnation and node.
Under it a holder updates a constant number of fields and reads the domain's clock at most once. It
takes no other lock and never waits, so the critical section bounds every wait for it. Two tasks
meet at it only when they move messages of the same branch on the same node. The lock orders the
count's updates and makes no lock-free claim, so no Loom model applies. What the count adds to a
batch is measured by `just bench-processor-branches`: its `counted_junction` cases hand a branch
task the batches of its `junction` cases, each counted from before the hand-over until its reader
has answered.

**The owner's rounds.** At each expiry scan the owner reads its clock and chooses the branches that
took no input for their `TTL`. It asks every node that runs a part of the domain's graph, and every
node that listens for its input, what it has in motion of them. A record can rest in the route
buffer of a server endpoint on a node that runs nothing else, and only that node can tell. It holds
no lock while they answer, so records are placed and reported meanwhile, and it checks each branch
again before it acts.

1. A branch with accepted work anywhere counts its idle time from this scan, and one that finished
   its last accepted message less than a `TTL` ago counts from that moment. A message that was in
   motion when the round began shows as one or the other, whichever node held it when.
2. Any other branch starts to drain. The owner tells its followers so before it asks again, and any
   other node with the question itself. A node that heard it refuses to start anything new in the
   branch, input and generator output alike.
   It wakes the branch's generator, which delivers what its routes buffered at once. No other part
   has to hear it, because each one finishes what it holds as before.
3. The branch is removed once a second round finds nothing in motion on any node, every node has
   heard that the branch drains, none has taken a hold since the round before, and every node still
   runs the process that answered then. Two rounds are needed because the nodes answer one after
   another: a message can leave a node before it answers and reach another one after that one has.

A branch that still finishes something stays draining. The node that ends its last hold marks the
branch's count as finished and wakes the one task that reports such branches to the owner, which
asks again then instead of at every scan. The marks stay in the counts, so neither node keeps a list
of branches. A node that takes in the owner's whole table reports its finished branches once more,
because an earlier report can have gone with the service it replaced.

While a scheduled node cannot answer, one that only listens for input included, the owner decides
nothing about any of these branches. A follower the schedule does not name is asked only while it is
live. A live node that [runs no graph](control-plane.md#a-node-that-runs-no-graph) has nothing of
any branch, so the owner goes on without it, unless a reorderer there is to bring back its rows. A
follower that has no table from this owner refuses the question, as one that started again does
until the owner publishes something. The owner then sends its whole table before it asks again, so
that the branches of a partition that takes no input any more expire as well. A node whose clock
cannot be read reports a finish it could not date as work in motion.

**Nodes without a table.** A node that only listens for the domain's input does not follow the owner
before it has asked it for a place. So the owner says with each question whether the branches it
names live or drain, and such a node does three things in one step before it answers:

- It gives back whatever table it has of the partition. It can have the one of the owner's earlier
  run, or one it read by itself, and nobody corrects either. The next record there asks the owner
  for a place, and the node follows the owner from then on.
- It closes its counts of the branches that drain, and then reads them. So nothing starts in these
  branches on this node after its answer. A branch it does not count has nothing in motion there.
- It reads its counts of the branches that live. That word opens no count again that has heard of
  its branch's end, because it can be the older of the two.

A record for a draining branch waits where it came in, and a table that its node reads while the
question arrives can be older than what the owner said. The node then reads the table once more. The
first scan of an owner asks each of these nodes even if no branch is due, so that a record which
waits there by a former owner's table turns to this one.

**What sessions hear.** A `BLOCKING` session that stopped reading holds back its relay until the
branch of its unread rows takes nothing new any more. A follower's table says when that is. A node
that follows no partition hears it from two others:

- The partition's owner lists each branch as it starts to drain and as it is removed, whether by its
  `TTL` or by the limit. Once the followers have heard of it, a task of its own takes the list and
  tells the nodes whose sessions read a relay of the partition's branches, by the [subscription
  interest](interconnect.md#membership-consensus-and-bulk-transfer) the cluster announces. It tells
  each until the node has answered or left the cluster. No key and no scan waits for that, and the
  list holds only the branches that ended since the task last took it.
- The node that hands a relay's rows on looks at their branch once the nodes with sessions have
  them, and tells those nodes if the branch has ended by then. So rows that were on their way while
  the owner told everyone are let go as well.

A node that has the owner's table takes the relay node's word only about a branch that the table has
passed without naming it. About any other branch the table is the better witness.

Such a node counts the rows its sessions get without asking anyone, since the relay hands nothing
else on before the node has taken them. No table ends these counts there. So a view leaves out the
counts that no table names and nobody uses. It looks for them when it keeps as many keys only for
counts as its table has branches, and twice as many as were left the last time.

The owner's process can end after it removed a branch and before it told these nodes. A session
there that reads nothing then holds its relay back until it reads on or ends.

A node that starts has nothing in motion until its reorderers have the rows of their last copies
back, and its word before that would end branches that still hold rows. So the owner names, in each
question, the partition's reorderer units that its schedule places on the node. The node refuses
until it runs every one of them and each has restored its branches. The owner asks nobody before its
own node has published the domain's schedule, or while one of these units runs nowhere, and holds
its own reorderers to the same rule. Only reorderers bring back rows in motion: a window's rows are
state, and what other processors hold is never copied. A unit that [gave up restoring them on its
node](shutdown.md#restoring-processor-branches) keeps every branch of its partition until it moves
or the node restarts, so the rows of its copy are still wanted when it reopens. The owner's word is
enough. A node that comes back with an older schedule than the owner's counts the rows of its own
copy, which is at least as new as every replica's.

Whether a branch drains is not persisted. An owner that is restored, promoted or installed again
starts with living branches, and a branch that was draining under its predecessor takes input again
until its `TTL` is found to have passed once more.

The Kani proofs `branch-expiry-drained` and `branch-expiry-quiet` establish the two decisions for a
bounded model of nodes that pass messages on while they answer, and the
[Shuttle checks](#protocols-and-their-checks) race the production count and the owner's rounds with
new input, a late answer and a generator's next output, over nodes with and without a table.

### Materialized relay entries

One assigned materialized-relay originator owns updates. The state contains at most one latest
record for each branch. Its origination capability moves into the branch runtime or the
scheduled relay-state task and cannot be cloned. That task owns an ordinary map of mutable branch
records. An established branch retains its row publication: timestamp comparison uses the owner's
record, then publishes one immutable Arrow-backed row view. It acquires no shared-map shard and
does not republish or scan branch membership. A larger high watermark wins, then a larger low
watermark; equal watermarks retain the first record and advance no revision.

Replacing an existing branch's record is admitted under the originator's assignment generation.
Adding the first record for a branch or evicting a branch also
changes the branch lifecycle, so that narrower operation uses the assignment barrier and advances a
branch generation. The persistent membership publication changes only at those boundaries or a
snapshot installation. Eviction first clears the exact row publication, then withdraws that member.
Recreation allocates a new publication; a retained ended member never attaches to it. Rebinding
waits for operations admitted under the preceding assignment before rebuilding the new task's
mutable selections from the published views. Previous writer tokens refuse further mutations. A
schedule change that places a relay again rebinds every unit of it a node keeps owning, including
the partitions that did not move, so the node stops the relay-state task of each kept unit before
the rebinding, while the relay's local dispatch is gated. The task applies the rows already queued
to it under the assignment they were dispatched in, and its successor starts with the originator
the new assignment issued.

Domain routing retains one materialized publication per relay and its relay-state epoch. The
installed state-replication routes supply the relay's immutable branch index. Dependency reads and
generator ticks load that retained relay index and the installed row views, rather than looking
up or iterating node-wide materialized-state or epoch registries. Branch existence comes from the
parametrizer partition's table on the node; placement identity comes from the shared immutable
assignment publication.
Live state owns absence: an empty branch does not fall back to the relay snapshot, and a
missing live row does not fall back to a pre-eviction stored snapshot.
Cold installation and public observation retain their lifecycle registries.

A snapshot capture holds the assignment boundary only long enough to take immutable row views,
their revision, their owner history, and their branch generation. The Arrow columns stay shared,
and sealing and encoding happen after the boundary is released. A capture whose assignment ended
before it was sealed is given up. A snapshot from an earlier owner history or branch generation
cannot restore state that a newer owner or eviction superseded, and installation refuses a lower
revision within the same history. A cached sealed snapshot answers a current read only when its
owner history and revision still match.

A sealed snapshot says nothing about the assignment it was captured under. The binding of an
assignment carries a count of this node's own assignments, which another replica of the same relay
need not share, so the count stays inside the process. Every node that keeps the rows of one
revision therefore saves the same bytes, and a [recovery](shutdown.md#when-the-former-owner-is-gone)
can tell by their digests that its copies agree. A node that is assigned the relay again keeps the
snapshot it has sealed.

One sealed generation is cached and one build is admitted per placement; outstanding readers and
captures keep only their selected row views and shared Arrow carriers. Publication never copies a
row payload or a whole relay for an established update. Snapshot archives and storage ownership
retain the current container and backup contract.

Description and fetch are separate bounded exchanges. If the selected owner replaces its sealed
generation between them, fetch reports the typed not-ready outcome instead of substituting bytes
or retaining another generation. A withdrawn assignment reports unavailable. Materialized
dependency reads feed these outcomes into their declared wait, skip or default policy, as they do
for absence at description time; a later read describes the current generation again. Transfer
I/O, framing, length, digest and decoding failures remain errors. Generator reads retain their own
failure-and-retry contract and never reuse a generation that the current owner did not authorize.

A stopped backup selects materialized checkpoint readers alongside its other state from one
immutable database view. Those readers keep the selected namespace, metadata and chunks through
bounded group conversion, even if a later publication replaces or reclaims the generation.
They retain one stored chunk and one charged group at a time and publish no runtime state.
Running and paused backup capture continues to borrow current row views under the assignment barrier.

A message that `REQUIRED WAIT` holds waits for the inputs its read consulted, and nothing else wakes
it. For each dependency the read consults the units that may hold the key's row: the key's unit and
the unit its previous partition count placed it in, or every unit of the relay while the key's
origin decides. A unit this node keeps is followed through its installed states, which its
publication announces whenever a state is installed, ended or reclaimed, and through the branches of
each state the read consulted, which the state announces once a branch's first row or its removal is
published, or a snapshot of another branch generation or a later owner run is installed. A newer row
of a branch that already holds one announces nothing. A unit another node owns is followed through
this node's held question to that owner ([Awaited Materialized
Units](interconnect.md#awaited-materialized-units)). A read that a hold of the relay's state kept
back waits for that hold to lift, one whose branch an unplaced relay's partition view did not show
waits for the view, and every wait follows the domain's installed revisions, which move where a
key's row lies. The node-wide wake of every parked message on any change is gone, and so is its
timer.

The wait registers before the read it waits after. A read that finds a required row absent takes the
scope of what it consulted; a registration that covers that scope was made before the read, so the
message waits on it, and otherwise the waiter registers on the scope and reads again. A message
whose row is present takes no registration, so the read of a ready message pays nothing, and the
update path notifies only when which branches hold a row changes: the state counts each change once
it is published, and a waiter takes the count before it reads and waits past it. The count is the
node's own rather than the branch generation, which a snapshot of a later owner run may set back to
a number seen before with other branches. A burst of changes wakes the waiter once, and every wake
reads the dependencies again from the first declaration. A branch task keeps one registration for
all the messages it parked and drops it once none waits, which withdraws its units from the question
to their owners. The scope is the relay unit, not the key: a branch's first row wakes the messages
parked for the unit's other branches too, which read again and wait again. Moving the wake into each
branch's own part narrows it to the key ([Branch Ownership
06](https://app.clickup.com/t/86bd1z3bd)).

The registered `materialized-publication-lifetimes` property exercises bounded updates, captures,
deletes and rebinding, then restores every captured schema, logical value, watermark and branch, and
requires that the node which keeps them saves the same bytes.
Production-owner Shuttle checks cover update/capture, eviction/recreation, assignment replacement
and required-wait registration without a polling timer. The Loom invariant
`server.state-assignment.drained-publication` proves the synchronous admission drain observes
preceding writes; its relaxed completion weakening must fail. ArcSwap internals are opaque to
these models. Supported Turmoil transfer checks establish network framing and replacement scope,
not disk durability or whole-cluster recovery. The external chaos `lifetimes` workload qualifies
materialized state against immutable images in the smoke and soak suites. The same-host `just bench-materialized-state` measures row
and batch cost for 1, 256 and 4096 branches, allocation and captured-carrier retention; instrumented
benchmark smoke execution supplies coverage, not performance evidence. Assignment/capture
barriers and sealed-cache locks are tracked by Deloxide; async notifications and opaque publication
internals remain outside its detector.
`just test-deloxide`, `just test-deloxide-order` and `just test-deloxide-stress` include the materialized-publication diagnostic
process, which starts the detector and exercises timestamp replacement, capture, sealing,
installation lifetimes, rebinding, lazy relay installation, branch eviction and bounded complete
snapshot properties. The latter also checks potential acquisition-order cycles among tracked lock
instances. Each selection retains its own evidence alongside the other diagnostic processes under
`target/deloxide/test-deloxide`; these instrumented executions supply correctness evidence, while
the ordinary native benchmark supplies the row-publication cost measurements.

Sealing lays the container of one captured generation out before it encodes any of it: how the rows
fall into groups, and the most bytes the whole container can take. It then encodes the header and
one section after another in the order they are stored. While the node's [staging
area](./backup-and-restore-architecture.md#staging-room) has that much room now, they go into one
file, whose room is taken at once. Without room nothing waits, since a stop, a planned move and a
reader on another node wait for the result. A save then encodes the container straight into the
chunks of the state store, after one run that only counts, because chunks are filed under the
container's digest. A description for another node takes the same counting run, and the transfer
encodes the container into its stream. Every run over one captured generation makes the same bytes.
Row projection and its IPC result share one bulk admission and one CPU job; projected columns never
wait for a second grant while holding the first. Typed identity conversion is charged before it
allocates. The relay keeps the generation it saved or described last for the next node that needs
it: in its file, which it gives up as soon as somebody needs that room, or, when there was no room
for a file, as the captured rows, which it lets go of as soon as it saves newer ones. A kept file
takes no memory that grows with the container's size.

Every step of encoding or opening a sealed container charges what that step builds, by one rule
both the pool and a page's set-aside memory use, and a debug build asserts the rule where the step
allocates, so an underestimate fails its owner's test rather than a node:

- A group's identity seal charges its records' remote keys with their heap and the string a
  datetime's text writer frees as it grows, the one arena block whose capacity holds the
  serializer's resolvers for every identity beside the most one key's archive holds at once, and
  the section the keys archive to at most, counted from the keys.
- A group's column seal projects its rows into arrays allocated at exactly the sizes the rows'
  layout counts, and charges those buffers, the gather's working memory for every source batch,
  Arrow's IPC writer, whose copy of the body grows as a vector does and holds up to three times what
  it writes while it moves, and the section: the framing of the schema's empty section, one
  alignment more for the lengths a non-empty batch's messages carry, and the padded body.
- The header takes exactly its archive.
- Opening an identity section charges, from its length, its aligned copy and the remote identities
  it decodes into, which the expansion of the remote form's representation bounds, and keeps what
  the branch keys it converts into hold, counted from the decoded keys, within the bound a reader
  admits from the section's length alone. Opening a column section keeps its bytes, which the
  decoded batch reads in place, beside the decoded schema and arrays, and borrows the array data
  each array is built from.

Groups fill by the same section bounds the seals charge, so a page's plan and its container agree.
The owner tests hold every rule against the most its step holds at once, which the test build's
allocator measures on the step's thread. Periodic writers select their namespace before executor
admission, write one 64 KiB database chunk per batch, synchronize the chunks, then synchronize the
replacement checkpoint header. A relay's writer also saves between its intervals when the relay's
unit waits to see a revision stored, as after it gave rows away. Such a save moves no regular one,
and it offers the revision to the replicas only when something waits for that
([Confirming a forget](#confirming-a-forget)). A queued writer whose namespace was replaced is
inert, and a pinned reader continues through the same database snapshot. Replica installation
rejects a lower revision before clearing its current entries.

A node that reads the materialized snapshot of another one takes the staging room of its described
length before it opens the transfer, and gives that room back before it waits for more when a longer
generation replaced the described one. A replica takes no staging room. It writes each chunk into
its own state store as it arrives, has the store select the copy once its length and digest are
those of the description, and forces it to disk. Then it opens the stored rows, takes them into
memory and confirms the revision its store has. So a copy costs a replica one write, of the bytes
its owner sent, and the relay's checkpoint writer finds nothing left to save there. That writer
still saves what a replica applied itself before it lost the unit, and a save of it that ends beside
a newer copy takes nothing back: the store and the count of what is stored both keep the newer one.
Reader and replica release the response stream at EOF, before local verification or Arrow decoding.
Those local operations retain their own staging and memory admission; they do not keep Snapshot
request or connection-stream permits while waiting for executor work.

Metadata and Arrow decoding of a stored snapshot admit a section's encoded input and working
scratch together against the node's total. Framing input is released before the next read
to avoid retaining a stored reader's working charge across another admission. A generator reports
an impossible admission and retries a complete read on its next occurrence. The bounded memory owner
tests and the public relocated-generator contention scenario exercise this progress contract;
these async admission waits remain outside Deloxide's tracked locks.

A generator task retains at most one decoded remote source generation, including its metadata and
column admission charges. Optional retention first reserves the complete charge from the independent
`state_read_cache` pool, then returns the snapshot's `state_read` charges. Both read pools have
independent capacity, 1/16 of the node's memory each by default. Decoded snapshots use `state_read`
until a state is built from them, or through evaluation and dispatch, leaving Data available for
the work that completes the
read. A full cache pool returns the current complete read without caching or waiting for retention
space; its transient state-read admission ends with that read. Each occurrence describes the
currently selected owner again. Reuse requires the same owner, placement and complete sealed
envelope: length, digest, owner history, revision and branch generation. A revision alone cannot
identify contents after restart or restore. A changed envelope drops the retained generation before
replacement admission. Local routing, failed reads, paused domain time, a closed source gate and
ending intake release that view. The cache is task-local and volatile; it adds no shared map, lock,
waiter or publication protocol. An outstanding read shares the immutable snapshot and keeps its
admission until that read ends; clearing the cache releases the cache's reference without revoking
an admitted read. The public remote-generator regression and full-value authenticated transport test
cover reuse and replacement. Deloxide reaches the existing sealing locks, but does not observe the
task-local cache or async transport waits.

Kafka offset catch-up checks the revision before retaining or encoding a checkpoint. Its table
retains the optional explicit-start generation. First initialization publishes its
generation and resolved positions under the existing exclusive assignment barrier; another instance
that resolved the same start retains the current table and its committed slots. No new lock or
concurrent map is introduced. The driver rereads the accepted positions before it begins polling.
The production-owner Shuttle check
`shuttle_instances_apply_a_generation_start_once_without_rewinding_commits` explores two instances
initializing and committing independently. The public `@kafka_start_generation` and
`@kafka_start_generation_restore` workloads cover resume, restart, partition growth and restored
starts in the active, order and corresponding stress diagnostic selections; Deloxide observes their
lifecycle and storage locks, while the assignment atomics remain outside its detector.
Capture holds the assignment barrier only to select a conservative revision and immutable partition
topology; encoding retains that topology and reads shared offset slots after the barrier returns.
A commit included ahead of the captured revision is offered again by the following revision.
The native encoder writes into a staged file with the configured bulk-chunk I/O grant and separately
admitted serializer scratch. An owner whose staging area has no room for that file now encodes the
checkpoint in memory instead, under one charge of its bound and scratch, so no answer waits for
room. Bulk transfer carries bounded chunks. The receiver learns the checkpoint's length at the head
of the stream. Without staging room for it, it gives the stream back, waits for the room and asks
again. At EOF it releases its Snapshot stream, verifies the staged file, and admits native decoding
separately. It builds a replacement table directly from archived entries, checks
cancellation between entries, and publishes only under the replica's existing assignment token.
A failed conversion changes no installed offsets; rebinding rejects a delayed installer. No new
concurrent map, per-record lock, or atomic ordering is introduced by this transfer path.
A round that finds nothing newer acknowledges the held revision again through the existing replica
assignment admission, without encoding another checkpoint. An acknowledgement that sets out again
once the owner is back passes the same admission, so promotion or replacement prevents a retained
task from reporting progress through its former token.
The quorum wait for both committed and reset Kafka offsets has no deadline of its own. The
offset-state owner supplies the register-before-read wait mechanism, and the wait completes on the
replica report that satisfies the quorum: a replica that is slow while it lives costs the commit
latency, never failure, and a replica that leaves is replaced by one that catches up and
reports. A binding that leaves the offsets without a required replica, or that names one which
already holds the revision, satisfies the quorum by itself. No report follows it, so the binding
wakes the wait once it is published.

A source records where it starts, by a commit or a reset, while it opens its transport. A stop or a
change of its quiesce gives that attempt up, and its wait with it. Once the source reads, three
events end a commit's wait with its quorum unsatisfied:

1. **Ownership left this node.** The schedule took the unit from this node, because it names
   another owner or has no node for the unit. The replicas follow the schedule and refuse whatever
   is offered in an earlier owner history, so they never report to the former owner again. The stop
   compares those same histories, the committed owner's and the one the stopping run is in, and
   ends the unit's waits as `Superseded`.
2. **Drop.** `DROP INGESTOR` or `DROP DOMAIN` dropped the unit. A replica running no part of the
   ingestor withdraws its state copy at once and answers later offers with "not ready", and nobody
   reads on from the dropped ingestor's position. The drop passes its own explicit stop disposition
   (`IngestorUnitStop::Dropped`) rather than relying on a missing lineage entry, so an owned unit
   without a lineage entry (such as during a layout shrink or schedule-only pass) still waits, and
   ends the unit's waits as `Dropped`.
3. **Enforced stop.** `STOP ENFORCE AFTER` or `ENFORCE '<id>'` reached enforcement while this node
   still owns the unit. Immediately before cutting what the source has in hand (`cut.cancel()`),
   `stop_ingestor_unit_waiting` ends the unit's waits as `StopEnforced` (both while the teardown's
   report is still pending and on a returning node that sees an enforced stop whose report is
   already committed).

In every one of these three cases, the stop marks the unit's `UnitOffsetOriginator` watch after it
has told the source to stop. The commit that waits, and each one the source still makes as it
closes, then fails with that cause's typed `StateReplicationError` unless its replicas already hold
the revision (in which case it still counts as confirmed). To the source this is a confirmation
that failed: it rejects the position, finds the stop before it makes another attempt, and ends, so
it delivers nothing again. A planned `STOP` without `ENFORCE`, a move, an `ALTER` or a node save on
a unit this node still owns never marks the originator, and its stop waits for live replicas for as
long as they take.

### Pass-through and terminal nodes

A source learns a message's outcome from its acknowledgement root, which completes once every
share of it has been answered. Each graph node kind does one of two things with the shares its input
rows carry, and its code decides which.

A **pass-through** node can name the input rows each of its output rows came from. It gives every
output row shares of exactly those rows: the input row's own share, a descendant of it when several
routes take the same row, or the merged shares of the records a correlator joins. It answers at the
node only an input row that ends there, such as a row no route takes or a duplicate it drops, and
answers its own share of every other row once the rows that carry it are in their relays. The
source therefore hears the outcome only after every row that came from its message has finished
downstream. A WASM processor names those rows by the lineage its guest returns, in whatever mode the
guest implements: an input the guest carries into output rows hands its share on with them, an
input it decides itself ends at the node, and a row that carries no input is a new row.

An aggregating node, such as a window, cannot say which input rows a result came from, and is
**terminal**. It answers each input row's share at its own completion point, and each result it
emits is a new row: it starts its own root on the domain's root tracker, which the branch task
resolves once when it starts and never per result, and it carries no share of any input row.
Nothing waits on a result's outcome, a drain counts it only while it is in motion, and a result that
fails is handled by its route's error rules: it fails no input row and makes no source send anything
again. Only a materialized `REQUIRED WAIT` dependency parks a share; a row a reorderer or a
correlator holds keeps its share active.

| Node | Role | Where an input row is answered | What an output row carries |
| --- | --- | --- | --- |
| Junction | Pass-through | A row that `FROM … WHERE`, `FILTER WHERE` or every route's `WHERE` leaves out is answered at the node, any other row once every route that keeps it has handed its output to the route's relay | The input row's shares, or descendants of them when several routes keep the row |
| Deduplicator | Pass-through | A duplicate is answered at the node as it is admitted, a first occurrence as a junction's row | As from a junction |
| Reorderer | Pass-through | A held row keeps its share, active, until `MAX TIME` or its route's flush releases it, and is then answered as a junction's row | As from a junction. A held row that a branch continues with after its node was lost carries the share of a new root of its own, started at the restore: the share it had belonged to a source that was answered already or sends the row again |
| Correlator | Pass-through | A waiting record keeps its share, active, until it pairs or its `MAX TIME` passes. A waiting record that matched an arriving record but was not chosen, and a record a `DROP` timeout ends, are answered at the node. The share of a record that a branch restored from its saved copy ended with the server that held it, so the restored record starts its own root on the domain's root tracker, and a drain and a backup wait for it as they waited for the share | A pair carries the merged shares of exactly the left and right records it joins, and a timed-out record that `SEND TO` sends on carries its own |
| Reingestor | Pass-through | Once its route has handed a descendant of the row's share to the entry point of the row's new branch | A descendant of the incoming row's share, in its new branch |
| Inferencer | Pass-through | As a junction's row. In every mode, `STATE` included, each output row comes from exactly one admitted input row | As from a junction |
| WASM processor | Pass-through, as its guest declares | An input the guest decides itself, as `acked`, `nacked` or a message error, is answered at the node, and an input it carries into output rows once those rows are in their relays. The success of either waits, besides, for the checkpoint of the callback that decided it. An input the guest still holds when its branch ends is answered as not processed, with the reason, as the branch ends | The merged shares of the inputs the guest carried into the row, so a guest may hand shares on through an aggregation of its own. A row that carries no input is a new row: it starts its own root on the domain's root tracker, as a window's result does |
| Window processor | Terminal | At admission into the window's state | A new root |
| Generator | Origin | It reads materialized state and has no input rows | A new root for every row. The generator answers its share once the relay admits that row |
| Emitter | Terminal | At its emitter completion point, which its publishing `MODE` selects; see [ACK Semantics And Effective Delivery](emitters.md#ack-semantics-and-effective-delivery). An emitter that commits on its own answers the rows it staged at its commit, and rejects them when it ends uncommitted. When the emitter's task ends, or a batch it fails as a whole can no longer name its rows, only the rows no answer resolved fail, and a row already answered keeps its answer | It writes no rows into the graph |

An error arm ends a failed row as a terminal node ends its input: the row is answered once the
relays have accepted every record the arm sends, and each record is a new row that carries no share;
see [Message errors](processors.md#message-errors). A `DETACHED` consumer receives every row with no
share, because the relay gives shares only to its attached readers and answers the upstream share of
a batch without any as soon as it has stored the batch. So in either role a detached consumer passes
nothing on and answers nothing. A change that adds a node kind adds its row to this table.

A window, a WASM processor and a relay that answers for rows others keep confirm a row only while
the state that counted it goes on. When a forced recovery left that state behind on a node that
still runs, each of them refuses the row instead ([The holds of a schedule
swap](#the-holds-of-a-schedule-swap)).

Every holder answers each share it keeps exactly once. When one output route fails, its owner
reports only rows that route could not hand on; rows already accepted by another relay remain
answered as accepted, and rows held by another branch or callback keep their shares. A share
dropped unanswered leaves its root pending until the root's last handle is gone, and the root then
resolves as not processed, so its source sends the message again or loses it. Some paths still
break this section's rules, and each is a defect recorded on the task that repairs it:

- the rows a reorderer holds and the records a correlator holds when a branch is evicted by the
  branch limit, stopped, altered or moved, and the output waiting in a route's buffer when the limit
  evicts a branch, which go with the branch ([Graceful Lifecycle
  05](https://app.clickup.com/t/86bd1jrzn), [06](https://app.clickup.com/t/86bd1jt22),
  [13](https://app.clickup.com/t/86bd1jw8y) and [15](https://app.clickup.com/t/86bd1jxff)). A branch
  whose `TTL` passes holds none of them, because it [drains first](#what-a-branch-has-in-motion);
- a deduplicator, which remembers a key at admission, so a row that failed downstream and comes
  back is answered as a duplicate ([Error Handling 16](https://app.clickup.com/t/86bd54fhv)).

### Acknowledgement state

Each ingestor attempt owns one in-memory acknowledgement tree. Fan-out reserves shares in an atomic
pending count, and each completion resolves one share with a compare-and-swap. A second atomic word
encodes either a typed tracking state with its active-share count or the completed state; its
reserved raw representation stays inside the encoding's owner. That state records whether shares
still count against ownership handoff; a message parked on materialized `REQUIRED WAIT` does not
keep a handoff blocked. Its processor holds one park guard per retained message and drops it before
it acknowledges, so the acknowledgement removes the share the holder owns. For as long as the message
waits, the domain's root tracker counts its parked shares, which the readings of a [domain at
rest](#a-paused-domain-at-rest) look for. A processor keeps a parked message in its queue, with its
guard, while it reads the message's dependencies again, and takes it out only once they decided what
becomes of it. A message whose dependency is still absent never left its park, so the re-evaluation
publishes no progress and makes no share active, and whatever ends the read early finds the message
where it waited. A window holds no share to park: it completes each row's acknowledgement as it
admits the row, and each window result starts a new root on the domain's root tracker, as a
generator's row does, which nothing waits on and which a drain counts only while it is in motion. A
WASM guest's output row that carries no input starts its root the same way, from the tracker its
branch resolved once when it was created.
Remote ACK progress publishes a monotonic sequence with the root's parked handoff state. An
upstream remote share follows that state, and its root publishes the resulting transition farther
upstream. A delayed progress event cannot reactivate a newer parked state. Terminal ACK resolution
still owns the pending share and releases the parked guard with it.

A handle owns an active share only when its attachment reserved a pending share. An attachment that
finds the root complete may observe that root, but cannot park or remove a share owned by another
handle. Resolution removes the owned pending share before changing active-share tracking, so a
terminal transition cannot make an unsuccessful attachment look like active work.

Root trackers count attempts rather than individual shares. Their transition ordering may briefly
overcount but cannot let handoff miss active work. Exactly one terminal transition takes the
one-shot sender from its slot and releases that guard before notifying the waiter. ACK trees,
shares, and trackers are volatile hot-path state and are never persisted.

A tracker keeps current counts. Alone it tells only when nothing is outstanding, which the tracker
of a running ingestor may never show. A wait for the ingestor's *older roots*, those its tracker
counts as the wait opens, therefore gives the newer ones a group. While the wait is open, every root
the ingestor begins joins the group, and the older roots are those the tracker counts beyond the
group. A root of the group changes the tracker's count and the group's own under one short lock, and
the wait compares the two under the same lock, so it never sees one change without the other. An
older root takes no lock: its release finds the count observed, as it does for a drain, and wakes
the wait to compare again. A tracker has at most one open wait, and others take their turn in the
order they came. A root whose group ended stays in it for its own bookkeeping and counts as an older
one for the next wait, which it wakes as it leaves. With no wait open, a root that begins reads one
flag nobody writes, kept away from the counts every root writes, and a release does what it did
before. The lock makes the comparison exact, so the wait claims nothing about memory ordering.
`shuttle_the_wait_ends_with_the_last_older_root_while_newer_ones_begin`,
`shuttle_a_root_of_an_ended_wait_wakes_the_next_one` and
`shuttle_roots_that_park_beside_a_wait_keep_every_count_exact` explore it. The wait keeps two
blocking locks, one for the open group and one for its counts, and nobody holds both. The Deloxide
lane's `deloxide_older_roots_beside_new_ones` has several threads meet at them.

A WASM branch holds back the success of the inputs a guest callback decided with one more attached
share per input. The branch task owns those shares until the guest has saved and resolves them
itself: it releases them once the save is in memory and negatively acknowledges them when the guest
cannot save. Holding them needs no lock and no shared registry. The inputs the guest has not
decided yet stay with the branch, which owns their shares alone; only its instance can decide them,
so dropping them with the branch answers each one negatively, once, with the reason, whichever way
the branch ended.

A share a node forwarded to another node with a relay delivery is one row of its delivery's
correlation at a fixed routing position, kept under that position's short guard with its admission
phase: before admission, its count of sweeps toward the delivery's admission bound, and after it,
the process epoch of the receiver run that admitted it. A report, the admission, a terminal outcome
and a sweep at the delivery's captured cadence each lock only that position and check its exact
generation. Whichever of the terminal outcome, the delivery's own failure and the sweep takes the
row out resolves the share, so exactly one of them does. The sweep takes an admitted row out only
once the transport's live-node set or its bound peer run shows that the receiver run ended; a report
publishes progress on the row's acknowledgement for the ingestor but decides nothing about the row,
and a report after the removal finds no row. The sweep takes expired rows out under the
guard and resolves them after releasing it.

Registrations publish the earliest wake deadline through one inline guard in the registry. A
registration whose deadline is no earlier does not notify the driver or scan correlation positions;
an earlier deadline changes its selected timer. Each due scan consumes preceding announcements before visiting positions and
merges its result with arrivals racing that scan. Deadline guards are released before position
guards or acknowledgement resolution, and every scan and notification yields for cancellation.

Brokered emitters keep each publish's pending answers in the shared `ConfirmationWindow`. When a
publish fails, the window polls every remaining answer once without waiting and settles the
confirmed and rejected records before returning the failure. Unanswered or failed answers keep
their records unresolved for the host's retry. The read uses
`nervix_primitives::task::unconstrained`: Tokio's exhausted cooperative budget can otherwise make an
already delivered channel answer appear pending. This pass is bounded by the configured `MAX`
window size.

The window's Shuttle checks exercise settlement racing broker answers, window admission, a
driver's capacity below MAX requesting the oldest answer on demand, and deadline expiry through
the production owner. Shuttle does not model Tokio's cooperative budget;
ordinary primitive and window tests deliver more answers than one budget permits and verify that
every given answer is settled. [Execution Primitives](execution-primitives.md) owns the adapter's
behavior in each mode, and [Connector Contract](connector-contract.md) owns the publish outcomes.

The shared `ConfirmationWindow` holds one bounded group of RabbitMQ driver futures and messages
exclusively. A driver confirm can carry another message's return, so the window collects the group
and the RabbitMQ publisher attributes returns before refilling it. An interrupted mandatory
window retains positive answers whose return attribution remains unknown, rather than reporting
delivery; known returns and safe nonmandatory answers are settled once. The lookup borrows payload
contents and compares each message's complete prepared AMQP properties, including persistence and
timestamp. These immutable values come from its retained envelope and are reused on retransmission;
attribution adds no shared map or tracked lock. The Shuttle checks
`shuttle_a_return_followed_by_a_multiple_ack_rejects_only_its_message` and
`shuttle_a_deadline_never_delivers_a_partially_attributed_mandatory_window` drive this production
owner with selected callbacks and deadline events. They qualify the owner, not Lapin's opaque locks
or network framing; the controlled one-/three-node real-broker scenarios cover the wire exchange.
Deloxide does not observe these async waits or the driver's locks, and this path adds no tracked
blocking synchronization.

### Client ingestor endpoints

Each client ingestor a node executes has one endpoint task that owns every producer attached to it:
the batches each queued, the round-robin order among them, the batches handed to the execution's
intake or awaiting acknowledgement, and whether admission is open. Producers, the request intake,
the quiesce watch and lifecycle changes reach that state as ordered commands on the task's channel.
The connector installs the execution before publishing its first admission state.

The connector's task takes one batch at a time over a channel of one and publishes admission
changes from the same task. It dispatches validated Arrow rows through the host's request intake.
On stop, it closes the channel and refuses the batch it was handed and never took. The endpoint
refuses further batches once that channel closes. The host joins the connector task before the
endpoint learns that the execution stopped. If the node had to abort the task and the endpoint
still holds a batch handed to it, the producer receives an unknown outcome, since some rows may
have entered the graph. The endpoint task waits for those acknowledgements alongside its commands
and handles a resolved acknowledgement first. A resolution for an ended attachment has no
recipient.

A client batch has one tracked acknowledgement root for its window slot and drain. Each graph
message carries the share for its original row. Fan-out and merging extend or collect those
shares, so a negative acknowledgement settles the affected row and the root still counts the
other rows. A row's counter records its terminal result in the same atomic transition that
closes the row. The batch's last share publishes completion after all its row results are visible.
The completion path takes the existing root's terminal sender once under its blocking mutex.
Parking and resuming a row's last active share update the root's ownership-handoff count.

A single row uses the existing root state directly. A successful multi-row batch uses a compact
per-row allocation and takes the compact completion reply after the root settles. When a stop,
producer end or acknowledgement timeout ends the wait early, the endpoint reads the recorded
terminal rows and reports the remaining rows as interrupted or timed out. Their graph shares
still count until the graph resolves or discards them. The row protocol uses atomics and sends
through the existing acknowledgement completion boundary.

A producer's turn gives its next queued batch a slot of the window even while intake is busy.
A local producer's batch is then ready for intake. A batch that another node forwards first joins
the queue awaiting clearance while the endpoint asks the serving node over the producer's channel. The
clearance returns as a command, and clearances arrive in the order they were requested, so the one
that arrives names the oldest batch awaiting it, or a batch the endpoint has already refused, which
it ignores; the cleared batch is then ready for intake too. The intake takes a ready batch,
which already holds its slot. A refusal, a close, an end, or a detach answers or drops the batches
still awaiting clearance or intake, and releases their slots in the same
command, so a lost serving node never leaks a slot of the window.

After each command the task publishes its producer, outstanding, and window counts into plain
atomics that `DESCRIBE` reads, and into metric gauges it resolved once. Each count is exact when
written, and a reader may see one count of a change before another.

A producer's credit is memory the node holds before the client sends the batch. The session's
receive loop counts a credit request against the producer's window and hands it to a task of its
own, which waits for room in the node's `intake` pool while holding nothing, and for a forwarded
producer also asks the owning node to hold its share, taking the two nodes in the order of their
names. That task hands the producer's pump one outcome, the charge or its absence, and the pump
grants the credit or answers it as not granted. Neither the receive loop nor the pump waits for
memory, so the acknowledgements and other control traffic behind a waiting credit keep moving.
The producer's release, when its pump stops, ends every credit still waiting, and a charge that
finds the pump gone is dropped with its command, so its bytes return exactly once. On the owning
node the share is reserved the same way, by a task of its own raced against the producer's release,
so the link that every producer between two nodes shares never waits for memory; a share the link
holds goes with the batch that uses it, or with the producer's release.
`shuttle_a_credit_waiting_for_room_racing_its_producers_release_hands_its_pump_one_outcome` and
`shuttle_a_credit_whose_pump_stops_returns_its_memory_whichever_comes_first` explore the
production reservation task against room freeing, the producer's release and the pump's stop.
The credit is charged to the `intake` pool until [Node Memory
05](https://app.clickup.com/t/86bd821rz) replaces that pool with the node's one total, where a
credit is new work from a source. Asking for credit costs a producer one round trip before each
batch, which [Client producers: Send the next batch without a credit round
trip](https://app.clickup.com/t/86bd8pzfr) removes once that total exists.

A session's producer window, with the credits its pump granted that no batch used yet, is held
under one short mutex per producer. The receive loop takes a share of the window when a credit
request arrives and takes the granted credit a batch names; the producer's task adds a credit once
its memory is held and returns the share before it queues the reply of the batch that used the
credit, or the reply of a credit not granted, so a client that asks only after reading a reply
always finds room. The mutex never crosses an await.

### Client emitter attempts

Each running native client emitter has one actor for its volatile output. Its channel serializes
consumer attach/detach, prepared-payload publication, assignment, settlement, timeout and
cancellation. An attempt has exactly one owner and ACK reference. Revocation returns its worker's
batch and byte credit and marks that reference stale before the payload can be assigned again.
Sequential dispatch checks every earlier unresolved delivery of the same source relay and
branch; parallel dispatch counts assigned attempts against that stream's shared window.
The actor keeps only a bounded queue of completed references for duplicate ACK recognition.

A retained payload counts as Emitting work on the emitter's node until application settlement or
cancellation. Its prepared Arrow bytes and source members remain owned by the emitter host until
the result is applied. A consumer attached
through another node takes no charge on its serving node, and relaying a delivery there never waits
for memory: the serving node's relay asks the executing node for one delivery at a time, the next
only once the client took the last one, with that delivery's place in the client's queue of one
reserved meanwhile, and it reads the consumer stream at all times, so the settlements' answers on
that stream never wait behind a delivery. A session's consumer count and
window use one short mutex; neither that mutex nor a runtime map guard
crosses an await. A consumer read uses an asynchronous receiver lock only for that consumer; it
cannot hold the session receive loop or the ordered command lane. Settlement is a concurrent
request, so a quiescing command cannot prevent the application ACK it waits for.
The delivery owner keeps each consumer's line of assigned attempts itself, as delivery
identities, and hands the oldest to the consumer's reader when the reader asks for it. An attempt
leaves the line as soon as its assignment ends, so a line never holds an attempt the owner took
back, and the first attempt left unanswered past `ACK TIMEOUT` ends its consumer, whose readers
wait on a cancellation token the owner cancels before it offers that consumer's attempts again. A
consumer's route asks for an attempt only once its client's queue has room, and on the consumer's
end it withdraws what waits there, so no queue keeps the bytes of an attempt taken back.
The `shuttle_consumer_loss_and_ack_race_release_one_retained_delivery` check runs the production
delivery owner with deterministic attempt references and no timer wakeups to explore ACK versus
consumer detachment. The `shuttle_publish_cancellation_and_ack_race_release_one_retained_delivery`
check also races publisher cancellation against application ACK and verifies the retained
delivery's bulk charge returns once. The
`shuttle_a_consumer_ended_at_its_ack_timeout_hands_its_reader_nothing_after_the_end` check races a
reader's request for the next attempt against the end of its consumer at `ACK TIMEOUT`, and
`shuttle_a_consumer_that_ends_withdraws_the_delivery_waiting_for_its_client` races a client's read
against its consumer's end. Timeout timing itself is covered by the ordinary owner tests and the
public scenarios.

### Rust client request interruption

Each waiter retains what its reply must be in the exchange's existing pending registry: the kind
of the request it answers and, for a command, its expected execution reference. The reader checks
the reply's kind against that request, then a command outcome's reference, before it applies
anything the reply carries or delivers it. A reply of another kind or a mismatched reference closes
the registry under the same mutex that removes the waiter, retaining the first typed ending cause.
Registration racing that end either obtains a waiter that is interrupted or observes the closed
registry; it cannot leave a request waiting on an ended exchange. The reader routes no later frame
after the mismatch. Dropping its future, including task abortion, closes the remaining waiters and
ends its exact event and attachment generation.

Ending the registry releases its remaining waiters in ascending request-identity order before
dropping the reader-ending notification. Registration and ordinary reply delivery retain their
hash-map operations; only the ending path collects and sorts the remaining waiters. The order
does not depend on the map's random hash seed. Completed and cancelled requests are already absent,
and a repeated close retains the first typed ending cause and wakes nobody again.

The exchange retains its reader handle until joining finishes, then clears it. A later close
cannot poll that completed join again. Cancelling interruption before the join completes keeps
the handle available for a later close to finish its cleanup.
The ordinary `a_cancelled_interruption_keeps_cleanup_owned_until_close_finishes` witness cancels
interruption while the reader has not yet stopped, then requires close to finish generation
cleanup. The foreign-restore owner witness also requires recovery to serve a new request.

`shuttle_a_foreign_reply_racing_registration_interrupts_every_waiter` drives the production reader
and pending registry with registration and cancellation racing the mismatched reply, and
`shuttle_a_reply_of_another_kind_racing_registration_interrupts_every_waiter` drives the same
interleavings with a domain listing under the command's identity. Each requires every remaining
waiter to be interrupted, its first typed cause to survive, and the later leadership frame to
remain unread. They make no claim about real network scheduling.
Both checks construct the production pending registry directly, including its ordinary random
hash seed, and run through the nondeterminism gate.

A restore stream captures its channel and session generation together. A foreign restore outcome
ends that generation only if it still owns the current session, so an intervening replacement is
not interrupted. Request and recovery state remain with the caller's original execution reference.
The protocol chapter owns the retry and uncertainty policy.

### Rust client attachment recovery

The client retains desired producer and consumer handles independently of their wire attachments.
Their weak registries are reached for attachment registration, admission changes, termination and
reconnect snapshots, not for discovering an attachment on each submission or delivery. Producer
wire entries include the exchange generation beside the attachment ID. A snapshot upgrades live
weak handles and releases its map guard before any handle transition or network await. Close/drop
removes desired entries, exchange termination removes its producer wire entries, and snapshots
prune expired weak handles. The
[concurrent map inventory](https://github.com/nervix-io/nervix/blob/main/tests/concurrent-map-inventory-ledger.md#rust-client-attachment-recovery)
records each map's access frequency and disposal.

Each desired handle has one lifecycle owner, with a short selected mutex over its typed attachment
phase and a watch notification for changes. Beginning or installing a restore checks that phase
and its exchange generation under the same mutex as close. Close is terminal: a restore reply
that loses that transition cannot install its attachment and releases the grant it obtained.
Another exchange loss can interrupt only the restore or active attachment of that exchange.
No lifecycle guard crosses an await. Submissions and deliveries keep their originating attachment,
so replacing it cannot retarget an uncertain submission or an application ACK.

The four production-owner Shuttle checks listed below race close with starting restoration and
with another loss during restoration. They establish that the handle stays closed and cannot
begin a subsequent restore. Public scenarios cover exchange I/O, late open replies, reservation
cleanup and delivery interruption; those network effects are outside these in-process checks.
[Client Session Protocol](./client-session-protocol.md) and its implementation manual own the
restoration and application-outcome contract.

Each native restore attempt captures its channel and exchange generation together before sending
the archive. If its verified reply cannot be decoded or names another transport request, session
termination checks that generation while holding the client's exchange mutex. It ends only the
exchange that supplied the stream, interrupts its pending requests and stops its reader; a
replacement exchange, even on the same channel, remains usable. The real-gRPC `restore_reply`
owner tests cover both arrival orders and a subsequent reconnect. The public
`client_restore_reply_validation.feature` scenarios recover a completed restore under the same
reference after both invalid replies, through the native client and CLI on one and three nodes.

### Node quiesce accounting

Every entity on a node keeps one set of quiesce counts. A drain reads them to decide whether the
node still holds work, and the hot paths that take a message in, collect it, park it on required
materialized state, buffer its output, or finish it adjust them.

Each total a drain reads is a counter of its own: everything the node holds, and the admitted
subset of it that a local drain waits for. A total summed across several counters at read time can
miss an item that is between two of them, because the reader loads the count the item has already
left and then the count it has not yet joined. A drain that misses the last item reports a node
holding no work while it still holds one, and an entity gate that believes that alters the entity
under the message. Messages parked on `REQUIRED WAIT` and outstanding force-flush obligations are
counted on their own for the drain's report, and neither exchanges items with the admitted count.

An adjustment that moves work between the counts raises every count that rises before it lowers any
count that falls, so a drain reading during the move sees at least the work the node holds. A
processor publishes its collected inputs, parked messages, and buffered outputs together for the
same reason: a batch that left an input collector for an output buffer was admitted work throughout
the move. Overcounting only delays a drain, while undercounting lets one conclude early, so the
ordering is chosen in that direction. The counts are hot-path scalars and are never persisted.

An ingestor's host counts input nothing acknowledges as admitted work of its unit: a batch, a
payload, a poll's answer, or a payload its pause buffer hands back. The rows such an intake leaves
in the open ingest group stay counted until a flush handed every one of them to its route's channel,
because nothing presents them again. A drain that stopped counting once a payload was decoded could
end the domain's clock, or replace the unit's graph, under a row still on its way. The count of the
intake that opened the group stays with the group, so an open group counts as one item however many
intakes filled it. What quiesces a unit makes its open group due at once, and the host flushes the
group before it waits for input or for another attempt at its transport, so a drain waits for
neither. The rate limiter judges each payload as part of intake. It consumes excess as a
throttled refusal, leaving the admitted work to finish through the planned operation.

A request an ingestor lets in is the ingestor's work until the last of its rows is handed to the
ingestor's routes, however long its body takes to decode or a route takes to accept it. An endpoint
request holds one item in either mode, whether it goes in live or is replayed from the pause buffer,
and so does a client batch. A graceful stop waits for no acknowledgement root that has yet to
resolve, so the
item is all that tells it of a request that waits for a data-path permit or for room in a route:
without it the stop would end the domain under the request, whose sender would hear that processing
failed. The item ends before the request waits for its acknowledgement. From there the graph counts
the request's rows, and the roots keep the request for the drains that wait for them, while a stop,
which waits for no held work, does not wait for a request whose rows are held. The item begins
before the decision that lets the request in is read, as the [client
batch](#client-batch-admission-fence) and [endpoint request](#endpoint-request-admission-fence)
admission fences describe. A drain therefore reaches the admitted count by read-modify-write once
the intake is quiesced. A stop's observation, which reads whether each ingestor still admits and
then what every node holds, reads the count that way. The other drains start after their side
quiesced the intake, and join each count they registered with that way before they read it.

A local drain reads these counts together with the domain's relays, ingestors, generators,
acknowledgement roots and emitters, and work keeps moving between them while it reads. No single
order of reads follows every move. A node that takes a batch from a relay counts it before the relay
lets it go, so the relay has to be read first, while a relay counts a batch a node publishes before
the node lets it go, so the node has to be read first. Each relay therefore keeps two totals on each
node that only rise: the batches it admitted, from senders here or from deliveries of other nodes,
and the batches it handed on, which every reader here has a share of and every other node that reads
them took. Their difference is what is on its way through the relay, and the admitted total is also
its admission sequence. A third count holds the batches its runtime readers here have not taken. A
batch is counted there before the relay counts it as handed on, and a reader counts it as its own
work before it leaves that count, so a drain reads the three in the order a batch passes them. A
batch that a branch asks its partition's owner about, or that waits with a processor's unit, still
counts as not taken. What a session's subscription has not taken never counts. A drain observation
reads every relay's sequence before and after everything else, and a relay whose sequence changed in
between counts as work still moving. A batch the observation missed reached the place where it rests
only after the read that would have counted it there, so it entered some relay between that relay's
two readings. The observation reads force-flush obligations first: a participant completes its
obligation after everything it did for the flush, including resuming a message parked on `REQUIRED
WAIT`, so an observation that sees the obligation complete sees that work as well. The totals cost
each batch two read-modify-writes on the node that owns the relay's unit and two on each node it is
delivered to, and the count of unread batches two for each reader. A drain reads them only as it
looks.

A node keeps two more totals of a relay whose owner is on another node: the deliveries it began to
that owner, and those that ended. They cost each such delivery two read-modify-writes. No drain
reads them, because the batch still belongs to the part that delivers it. A schedule swap does, to
tell a relay that is only busy from one that lets nothing through ([The holds of a schedule
swap](#the-holds-of-a-schedule-swap)).

A broker ingestor's batch keeps its acknowledgement roots counted beyond their resolution. The
ingestor host creates confirmed roots, and a confirmed root that resolves hands its domain and
ingestor counts to the completion that observes it instead of releasing them. The batch
acknowledgement drops the completion of every root that resolves while another is still
unresolved and keeps the completion of the last, which the ingestor loop drops once `acknowledge` or
`reject` has returned. The hand-over is part of the root's one terminal transition, so a drain that
reads the counts by read-modify-write never finds them at zero between a batch's last resolution
and its transport's confirmation. An unresolved root keeps holding them itself, unless it waits only
on `REQUIRED WAIT` state, which a drain does not wait for, and a completion that dropped before its
root resolved has the counts released as the root resolves. The same terminal transition also
counts the root as confirming on its trackers until that completion drops. A domain's stop and a
stopping node's save read that count, so they let every confirmation that a resolved root started
finish, without waiting for the roots that held work keeps unresolved; see [Acknowledgements On Their
Way](#acknowledgements-on-their-way) and
[Confirmed acknowledgements](./connector-contract.md#confirmed-acknowledgements).

An independently settled transport, currently RabbitMQ, gives every delivery in a parallel batch
its own graph acknowledgement. The task-local `IndividualBatch` polls those waits concurrently;
a refusal does not cancel a sibling's wait or requeue a sibling that succeeded. Each completed
wait keeps its confirmation guard through its own transport ACK or NACK. The batch owns one
optional position per wait and takes it exactly once. If settlement loses the connection, only
the failed and still-pending positions enter recovery; positions already confirmed or requeued
are excluded. This state is task-owned, bounded by the requested batch, and adds no lock or
concurrent map.

Each delivery's intake group reads the immutable `domain_routings` publication once. The
[concurrent map inventory](https://github.com/nervix-io/nervix/blob/main/tests/concurrent-map-inventory-ledger.md) records that cadence;
drain, status and clock handles remain retained by the ingestor host.

Transport failure does not drop the graph waits of admitted siblings. The same task retains them
to their outcomes before the ingestor reconnects and replays the retained positions; those outcomes
cause no more writes on the failed transport. Shutdown still ends the waits and counts both
retained positions and unresolved graph waits as unconfirmed.

An ingestor route's force-flush participant releases its partial batches into branch execution;
the admitted client submission's tracked ACK root stays outstanding until its downstream work
settles. For a model alteration with a shared relay gate, the control plane suspends the affected
ingestors on every node and drains those roots before closing the relay gate. Otherwise a flushed
batch could wait behind the gate whose drain waits for that same root. For the same reason an
affected node drains before the gate of a relay it delivers into closes. Intake and full entity
holds overlap on the same quiesce control: releasing one `EntityHold` removes only its share, so
the remaining hold keeps admission suspended. The client admission Shuttle check exercises that
overlap with racing batch admission; the public buffered alteration scenarios exercise delivery
through local and remote relay owners.

A task that must not publish while an ownership handoff has frozen its entity observes that freeze
through one watch, which registers for the next freeze change before it reads the freeze. A release
landing between a read and a registration wakes nothing, because the waiter does not exist yet, and
a task that missed one keeps a stale freeze that disables exactly the force-flush and deadline arms
that would have woken it again. The release lifts the freeze before it wakes anyone, so a waiter
that rereads it sees the entity thawed rather than parking on a change that has already happened.
The ingestor route task, ingestor branch maintenance loop, and processor branch task all take this
observation before deciding which force-flush and deadline arms to enable. Their wake contract is
therefore the watch owner's registration order, checked by
`shuttle_an_ownership_handoff_freeze_observation_registers_before_its_read` against the production
release path.

A planned move freezes a unit once it holds nothing and keeps it frozen until the whole hold has
drained, while later steps of the same hold still drain on the same node. A force-flush generation
ends only once every participant answered it, and a drain starts the next one only after that, so a
frozen participant that kept its obligation would hold back every later flush of the domain. A
frozen ingestor route or processor branch that holds nothing therefore answers a generation at once,
releasing nothing and leaving its parked messages parked; the route also needs an empty input
channel, since a flush takes in what the channel holds first. One that still holds output publishes
nothing into a state that may be captured and keeps its obligation until it thaws.
`a_frozen_branch_answers_a_force_flush_at_once_only_once_it_holds_nothing` and
`a_frozen_ingestor_route_answers_a_force_flush_at_once_only_while_it_holds_nothing` hold both
cases. Other data-plane waits on `watch` subscribe before their deciding read, or use an
existing receiver whose `borrow` leaves a subsequent `changed` able to see an intervening send.

### Acknowledgements on their way

A record is finished only once its source knows that it is. An emitter on node B delivers a record
that a Kafka ingestor on node A read. B has nothing of the record left, and A has yet to hear of it.
For that moment no relay, graph node or emitter holds the record, so none of the counts above shows
it. A stop that rested then would end the ingestor before it could commit the offset, and the broker
would deliver a finished record again after `START`.

A confirmed root covers that time on every node. An ingestor host creates one for each payload of a
broker, as described above. The node that takes in a row another node forwarded creates one for the
row: the watch that sends the row's outcome back drops the root's completion only after the
forwarding node queued that outcome. Each tracker keeps two totals of its confirmed roots that only
rise, those that resolved and those whose owner confirmed the outcome. Their difference is the
acknowledgements on their way, which a stop's view and a node's save show as one count for the whole
domain on that node. The resolved total is part of the view's motion as well, beside the relays'
admission sequences, so a root that resolved and was confirmed between two views changes the motion
even though neither view shows it.

Three orders keep such a view exact:

- **Answer, then let go.** Whoever holds a row answers for it before its count of the row falls, and
  a view reads the roots after every count of work. A view that finds the holder at rest therefore
  finds the answer on its way or in the motion. The delivery that takes a forwarded row in holds a
  share of the row as well, and answers it before the relay's count of the delivery falls. The view
  must not overlook the row itself either, so it reads the relays before the graph nodes, as the
  local drain does: a node counts a batch before it takes the batch from its relay.
- **Confirmed, then resolved.** A reading takes the confirmed total before the resolved one, so it
  never counts a confirmation without the resolution before it.
- **Apply, then settle.** The forwarding node applies an outcome some time after it queued it. In
  between, the sender's count has fallen and nothing on the forwarding node shows the outcome. The
  settling step of a stop therefore first waits until the application applied everything that had
  arrived, as [Waiting Until Received Envelopes Are
  Applied](./interconnect.md#waiting-until-received-envelopes-are-applied) describes.

The owner of a stop asks every node to settle only after every node's confirming view was quiet.
Take an acknowledgement that leaves node B for node A. If it set out before B's confirming view, that
view found it confirmed, so A had queued it before A was asked to settle, and it shows on A. If it
set out later, B's motion changed or B's settled view still shows it, and the round starts again. The
same holds for every node a row passed on its way, and a graph has no loops, so it holds for the way
back to the source. A node's save has no such round across nodes: it answers only for what set out
from the node itself.

A row that arrives with an acknowledgement costs its receiving node two more updates of the domain's
counts than a root that releases them as it resolves, and one more reference to the row's own root.
Nothing is allocated for it. A reading costs two loads, and only a drain reads.

`shuttle_a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it` runs the owner's rounds
over two runtimes and the real receive queue while one record crosses, or a retry delivers it, and its
acknowledgement returns. A stop that overlooks the acknowledgement rests only when a whole round passes
while the acknowledgement stays where it is, so each schedule picks a party that takes long, or none.
`shuttle_a_stops_view_never_overlooks_an_acknowledgement_on_its_way` holds the first order for a graph
node. For a delivery, `shuttle_a_view_finds_a_forwarded_row_gone_only_once_the_node_answered_it` holds
it beside a consumer, and the unit test `a_delivery_answers_for_its_row_before_the_relay_lets_go_of_it`
reads a view in the very moment the relay's count falls.
`shuttle_a_stops_view_never_overlooks_a_batch_a_graph_node_takes_from_its_relay` holds the order in
which the view reads relays and graph nodes, and the Loom models of `src/runtime_ack/loom_models.rs`
hold the memory orders of the first two. `tests/features/cluster/stop_acknowledgements.feature` holds
back an acknowledgement at each step of its way through three nodes and requires the `STOP` to wait, and
the [Stopped Confirmations](./cluster-chaos.md#stopped-confirmations) chaos scenario stops a domain over
a slow link.

### Partition transitions and key claims

[Repartitioning](partitioned-branches.md#repartitioning) describes partition epochs, key catalogs
and claims as part of the partition model. This section owns how they publish, wait and recover.

A committed change of a direct parametrizer's partition count begins the parametrizer's next
partition epoch. The activation is an entity-level swap of every entity the parametrizer reaches:
its relays, the processors it divides into units, and every node that reads rows from one of its
relays, reads the materialized state of one, or writes rows into one, whichever way it writes them.
The swap's gate drains and force-flushes those entities first, so no unit holds pending work for a
key when producers start placing keys by the new count. Each relay of the parametrizer gets new
boundary services for the new unit set. Its fan-out and its subscriptions are kept, as are the units
both counts share, with their readers and what they hold, and a branch that binds to the relay
afterwards is looked up in the new epoch's parametrizer partition of its unit. A processor's unit
hands its branches over to the next supervisor of the same unit, so a key the new count places
elsewhere stays where it was.

While keys placed under the previous count or an earlier retained layout may still lie outside
their partition, the epoch keeps a transition. A unit of a parametrizer, deduplicator, window
processor, WASM processor, inferencer that declares state or materialized relay that an earlier
count scheduled and the current count does not stays scheduled as a holding unit. A holding unit
takes no input: a parametrizer partition kept from before the previous count has no branch-limit
share and refuses new placements while remaining part of every transition-unit lookup, branch
listing and state read; neither a processor's holding unit nor the state task of a materialized
relay's is registered as a reader of a relay.

Each unit's owner publishes its holdings as one immutable value, replaced when the set changes,
never per record: every key it holds that the current count places in another unit, keyed by
fingerprint in a persistent ordered map, with that unit and how far the holder has given it away:
not at all, released to its claimant, or forgotten; the keys it claimed in the epoch; the claims it
has in flight; and how many keys have input that waits until the unit has found or claimed them. A
forgotten key stays among those it holds until its node and assigned replicas [have stored
that](#confirming-a-forget). The count of waiting keys changes when a key's first input begins to
wait and when the key settled, never for a further input of a key that already waits, so a waiting
batch publishes nothing. Claimants read catalog pages from that publication and DESCRIBE
PARAMETRIZER and the leader's retirement read the counts; neither reaches the owner's registry.

A claim moves one key's durable state from its holding unit to the unit the current count places
it in. Its key is `(domain, entity, epoch, branch key)`.

1. The claimant finds input of a key it does not hold while the key may lie elsewhere. It reads its
   catalog first when it has not: one page at a time from every other unit of the previous count.
   Then the key begins here or is claimed from the unit the catalog names, and its input waits until
   that has settled:
   - A processor's unit leaves the batches in their relays, unread and each in its place. It takes
     up one key at a time. Meanwhile the branches that run here go on reading their own input, and
     only batches of other keys without a branch wait behind that key. Once its claim has started
     the key's branch (step 3), the unit takes up the next key, so at most two are under way.
   - A materialized relay's unit parks the batches in its state task, as many as the relay's
     `CAPACITY`, and takes no further input while they fill that bound, so the relay holds the rest
     back. It does not wait for a batch to claim a key: its state task reads its catalog when it
     starts and claims every row the catalog names, since a row is read far more often than it is
     written and a row moved only by its next write could hold the transition open until its TTL. At
     most as many of those claims as the unit parks batches are in flight at once, and a batch for a
     key whose claim is in flight waits for that claim. With an inherited count, the holder uses the
     saved row's origin and the current branch tables to find which partition continues that row's
     branch. Another partition may have started a branch for the same key, and that branch does not
     get the saved row. The holder waits for the partition owner to confirm that the chosen branch
     was announced to the other nodes. The branch expiration scan paces the offers, which share the
     same one-at-a-time turn per node and domain as processor offers. The relay state task accepts
     an offer when it has room and no write already needs the same claim. The lookup and transfer
     use the ordinary claim path. The offer is valid only for the branch lifetime the claimant saw
     when accepting it. An accepted offer counts as work until it settles, so an ownership freeze
     waits for offers the unit already took. When the holder is also the claimant, its state task
     checks that the row belongs there and updates its origin in place before confirming the
     holding. For an offer without input waiting at the holder, the claimant asks the holder to
     forget the row after storing it and hearing that each assigned replica has it. Each receiving
     unit gives one background transfer a slot until its holder finishes forgetting the row. That
     keeps repeated offers from starting more work while replicas are catching up. Input of the
     offered key can join the existing transfer. If the holder has input of that key waiting, the
     ordinary rule below allows it to continue once the claimant has stored the row.

   Input that waits for a claim counts for a drain either way, so a drain waits for the claim. A
   processor's unit that ends leaves this input in the relays. The unit that follows it finds it
   there, and when none follows, it is refused with the unit's registration, so that its sources send
   it again. A state task that stops refuses the batches it parked for the same reason.
2. The claimant asks the holder to release the key. A processor holder stops the key's branch with a
   handoff, which drains its pending work and persists its final state, keeps the key in its
   lifecycle as a released slot, and answers with the key's lifetime and the descriptor of each
   checkpoint. The holding unit runs on, so [its branch sends what is
   due](#ownership-handoff-drain-before-freeze) before it saves the state that the claimant goes on
   from, also when it is released at rest. Every release names the start of the holder's part in the
   transition, a number that grows with each start of the unit's task across the nodes that run it,
   and the claimant keeps it with the branch as the claim's origin. Batches the branch held for
   `REQUIRED WAIT` are refused, since their acknowledgements cannot move between nodes. A
   materialized holder answers with the key's row. The request encodes a captured row outside the
   holder's state loop. Before sending the encoded row, the state task checks the current row. If
   the partition expired, evicted or forgot the row, the request finds it absent. If the row or its
   origin has changed, the request encodes the current capture. The holder refreshes the row's
   retention when it confirms the release. Stopping the state task or retiring its transition ends
   its outstanding encoding waits.
3. A processor claimant fetches each checkpoint through `FetchStateCheckpoint` on a Bulk stream,
   returning the received copy to its owning unit supervisor. Only the unit supervisor, while it
   still owns the unit and is not frozen for a planned handoff, writes the copy under its own
   placement as the placement's newest revision, in [the claimant's own
   history](#checkpoint-replication), and builds the branch as a restored lifetime with the
   holder's incarnation. A stale claim whose own unit left the server while its fetch was in
   flight cancels its fetch and installs nothing, so it cannot replace a newer replica copy stored
   there for the unit's next owner. The build reopens the branch's retained state through the node's
   bounded executor and memory classes, and when they are full it waits for a permit or for room
   rather than being refused and the claim tried again. It runs as an attempt: alone in the unit's
   supervisor while it makes progress, and once it waits, on a task of its own that reports the
   built branch back through the unit's commands. Meanwhile the unit answers its commands, its other
   branches go on reading, the key's input stays in the relays, and further claims build beside it.
   The claimant then starts the branch and persists its lifecycle, and only after that does the
   branch read the key's input, in the order it arrived; [Settling an installed
   claim](#settling-an-installed-claim) describes that save. A materialized claimant takes the
   released row as one Arrow section of the relay's schema, installs it in its state task before
   anything else of the key, and applies the parked batches in arrival order, keeping each key's
   latest record by timestamp.
4. Only then does the claimant ask the holder to forget the key, and only once [its own replicas
   have the key](#a-forget-waits-for-the-claimants-replicas) as well, except when [the holder's own
   input waits](#records-of-one-key-in-two-partitions). That input cannot hold up later records on
   its transport partition while a claimant replica is unavailable: the claimant asks once its own
   node stored the key. The holder keeps the removal in its published holdings until its assigned
   replicas store it, while the older record continues after the holder saves the local removal.
   The request names which confirmation its caller needs: the local save for the older record, or
   that save and replica confirmation for settling a claim. The local answer leaves the removed key
   published until the replica confirmation arrives.
   A parametrizer partition answers a placed record after its claimant save and table publication.
   It runs final forget requests one at a time outside its key-claim turn. A holder replica that
   cannot yet confirm removal keeps that request waiting, while the partition can place and claim
   other keys. A key withheld before the remote request lets maintenance try the next pending key;
   the next maintenance tick retries keys still pending. The claimant keeps each pending forget in
   its table until confirmation, and maintenance starts the next request after confirmation.
   The partition's maintenance also watches that saved removal, so it clears the published
   holding after replica confirmation even if the claimant no longer owes another forget.
   A processor claimant begins to wait for its replicas once its lifecycle is persisted, a
   materialized claimant once they were offered a revision of its state that holds the row, which
   its node has stored by then. The materialized state announces every raise of what is stored and
   of what was offered, and a state task with a claimed row not yet offered wakes on it, so the
   wait begins the moment the checkpoint writer's regular save has the row, or an earlier one,
   which the claimant asks for while [the holder's own input
   waits](#records-of-one-key-in-two-partitions). The task marks an announcement as seen right
   before it reads what is stored and offered, so a raise that lands while it is busy wakes it for
   another look. While the claimant's node keeps the forgets back for a [quiesced
   backup](#a-quiesced-backup-keeps-the-forgets-back), the claimant leaves this step for later. One
   request can name several keys of the holder, up to the payload bound of a command: every row that
   one save of a materialized claimant stored, or the keys that a restarted processor claimant still
   has to have forgotten and that its replicas have. A holder [frozen for a planned
   move](#a-planned-move-of-a-holder-keeps-its-released-keys) refuses it. Otherwise the holder drops
   the slots or the rows and the keys' state. It confirms a transition-settling request once its
   own node and assigned replicas have stored the removal; an older-input request only needs the
   local save. [Confirming a forget](#confirming-a-forget)
   describes that save and offer.

Release and forget are idempotent, and the holder keeps a released key's state until it is told to
forget it, so a failure of either side between the steps loses nothing: a claimant whose step fails
takes it again, and a claimant that restarted without the key claims it again. A processor or
materialized-relay holder that restarted before it was asked to forget the key restores the released
key as a live branch and releases it again; a parametrizer partition stores in its lifecycle
checkpoint whom it gave each draining branch to (and with which inherited origin the claimant asked),
so a restart, planned move, or failover keeps that branch draining and refuses to confirm it as the
former partition's own or hand it to a third partition until the claimant has it forgotten.
Likewise, when a partition owner, processor unit, or materialized-relay unit starts anew inside an
inherited partition transition—after a restart, planned move, or failover—any key whose stored
origin already names that unit in the current partition epoch is settled there: it is not published
as held outside its place, `DESCRIBE PARAMETRIZER` does not count it as pending, and an older record
in another partition cannot claim it back. A restarted claimant of an inherited partition still
reads its peers' catalogs so any former copy left behind by a restart between storing the key and
sending `Forget` is still forgotten. A holder that restarts between a forget request and its save
brings the key back as well; it has confirmed nothing, so the claimant asks again. A released slot
or row leaves without a forget only once its node knows that no partition of the parametrizer holds
the key's branch any more. Claim results reach the claimant's supervisor or state task through its
own command channel, so a unit keeps answering its holders' requests while its own claims are in
flight and two units claiming from each other cannot deadlock. A claimed branch's build that waits
for capacity reports the same way, and the end of the unit's moves (its stop, its handoff or its
retired transition) ends that wait. A retained branch that resumes once its origin is confirmed
builds the same way, and a forget or the expiry of its released slot while the build waits drops
what was built: the key's location then resolves as if the slot had never been retained.

When a processor claimant still runs its own outdated copy of the key, it removes that copy and
saves the removal locally before installing the newer copy from the holder. This self-forget does
not wait for the claimant's replica: the newer copy cannot be installed until it answers, and the
former holder still keeps that newer copy. The ordinary forget of the former holder waits for its
assigned replicas. The claimant's new branch withdraws the publication of its outdated copy.

A failed claim step of a processor's or a relay's unit waits for what can end its failure, with no
timer. Each attempt subscribes, before it reads anything, to the domain's installed revisions and to
the node's published state assignments, so what arrives while the attempt runs takes the step again.
A topology that changed under the step, or a unit the installed revision gives no owner, waits for
the next installed revision. A state identity not published yet waits for the next published state
assignment, and so does released guest state of a newer lifetime than this node knows, which a [WASM
reset](#claims-during-a-wasm-reset) began at the holder's node first. A request that fails on the way
is sent again by the transport once a connection to the
owner can carry it ([Sending A Request Again](interconnect.md#sending-a-request-again)), as is the
fetch of a released checkpoint, which starts again from its beginning when its connection breaks
after a part of it arrived. The scenario `A moved key's state whose link broke on the way is fetched
again when the link returns` breaks such a fetch. A fetch also subscribes to the domain's installed
revisions before reading the holder's owner and stops waiting on a disconnected or slow old owner
the moment a newly installed schedule moves the holder's unit elsewhere, restarting the claim from
its release step at the new owner. Likewise, when a holder refuses `FetchStateCheckpoint` with a
typed `StreamHandlerError::PreconditionChanged` because the unit left that server or the server no
longer holds the released revision or checkpoint history, the claimant waits on the holder or the
next installed revision and starts the claim again from its first step; every other fetch failure
that later attempts would meet the same way still ends the claim. A request whose owner's run ended is taken again
at once for the owner's next run. One whose owner left waits for the owner's return, since
membership can drop an owner for a moment without any change of the schedule, or for the revision
that names the unit's next owner, whichever comes first. Each attempt of a request has no deadline
of its own: it waits as long as the holder and the connection to it live. A holder that refused the
step as not ready or unknown, or holders that hold indistinguishable copies of the key, are waited
for until what they publish about the transition changes: on this node's own holdings registry when
this node owns the holder, and through the node's held question to the holder's owner otherwise
([Awaited Partition Holdings](interconnect.md#awaited-partition-holdings)). A holder that a planned
move gave to another node is waited for there, once that node refused the step as well. A holder
whose node no longer serves the state it released is waited for in the same way, and the step begins
with the release again. Every other failure fails the same way however often it is taken: a request
this node cannot send because it has no interconnect, which a node attaches as it joins, before any
graph runs, a refusal the holder failed, an answer of another kind, a key or a placement this node
cannot read, a fetched checkpoint or row that does not decode or install, a lookup larger than its
whole memory class. The step reports it once, at `error`, and is not taken again; the key's input goes on waiting where it is, and the key keeps its place in the unit's bound. A save that installed
claims or forgets wait for is not taken again either when it fails: it is reported once, and they
wait for the unit's next snapshot. The end of the unit's moves ends every step that waits.

When every node stops at once, a node that a step waits for can leave while no other one can take
its units over. The step then ends too. The unit refuses the input that waits for the key, because
nobody is sure to answer any more ([Saving What The Node
Holds](shutdown.md#saving-what-the-node-holds)).

A parametrizer's own partitions move the lifetimes of their keys by the same steps, with no
checkpoint to fetch. Each partition has one turn to claim, which a place request for a key another
partition may hold, or a maintenance pass over the claim catalogs, takes first. Whoever has the turn
waits for the other partition without holding its own partition's owner. It takes the owner only to
read the registry, to admit the released lifetime, to tell its followers and to note that the other
partition forgot the key. So an owner goes on answering claims, places and reports while its own
claim waits, and two partitions that claim from each other both finish, as when a count grows from
four to six and keys move both ways. Whatever replaces a partition's service or ends it, and a copy
of the registry for a planned move or a backup, takes the turn before the owner, so none of them
meets a half-done claim of that partition. A maintenance pass keeps the turn for all its keys. It
ends after the key in hand once its node begins a quiesced backup's copy, which needs the turn. An
installation that leaves the partition with its owner takes the owner alone. So does a node that
puts back the branch limit and the idle lifetime that a failed schedule set on such a partition.
Neither waits for the answer of another partition. A claim under way can wait for that answer as
long as the other partition's node cannot be reached, and the rest of the schedule, other domains
included, would wait for that node too. The claim ends in the same owner, which it reads anew at
each step.

The claiming partition asks the owner that its node's service of the other partition names, as every
question about that partition does. A node installs these services before the domain's execution and
before the rest of a planned move ([Moving a parametrizer
partition](#moving-a-parametrizer-partition)). So the claim finds the owner while the node still
builds the domain, and the next owner while the node still installs the move. Only a key of
inherited partitions has to be looked up first, in every partition that the domain's execution
names, so its claim begins once the node has built the domain. The partition that may hold a key
stays scheduled for as long as the transition lasts, and only that partition can say that it holds
nothing. So a node that cannot name its owner yet, or cannot look the key up yet, refuses the place,
and the entry point asks again.

An entity swap that enters a new partition epoch or partition transition still has fallible steps
after it installs the new partition services, such as stopping an emitter, rebinding reassigned
nodes, binding processor plans and error arms, clearing obsolete forced-recovery holds, and purging
superseded stored state. If a new-epoch partition owner began claiming moved branches before those
steps succeeded, a later failure would roll the node back to the previous epoch's in-memory registry
and drop the claimed branch after its former partition on another node had already confirmed
`Forget`, deleting the branch's state on retry. Likewise, registering a new epoch's holdings in
`PartitionHoldingsRegistry` before commit would overwrite an earlier in-flight transition's
publication (for example during a failed second growth of an inherited topic) and leave lookups
answering `not_ready` after rollback. Therefore:

- **Staged swap-pending partition owners.** During `install_parametrizer_partitions_for_swap`
  (`PartitionInstallMode::Swap`), every newly built partition owner that replaces an epoch or enters
  a partition transition starts with `swap_pending = true`, keeps its `UnitPartitionTransition` in
  `pending_transition` without calling `OwnerTransition::begin_with_given`, and starts no
  maintenance task. While `swap_pending` is set, `partition_owner_readiness` reports
  `OwnerReadiness::Rests` (so `Place`, `Release`, `Forget`, `claim_moved_keys`, activity reports
  aimed directly at the new epoch, and table-confirmation requests refuse with
  `NotReady(MovingUnit)`), while the previous epoch's staged service in
  `previous_parametrizer_partitions` continues forwarding draining activity reports to its local
  successor. Another node's swap is never blocked by this hold: draining work on the prior epoch
  uses `previous_parametrizer_partitions`, and live traffic on a node that already switched waits on
  `HandoffRelease::HoldEnded` just as it already waits for any server that has not yet installed the
  new epoch.
- **Deferred processor units and materialized relay state tasks.** Both replacement processor units
  and replacement materialized relay state tasks (in `rebind_reassigned_nodes` and
  `swap_relay_entity`) are queued in `DeferredSwapWork` until every fallible step — including
  `resolve_installed_forced_recovery_holds` and stored-state purges — has succeeded, so neither
  reads a former unit's catalog, claims rows, or asks another node to `Forget` while the local swap
  can still roll back.
- **Commit and rollback.** Once no fallible step remains, `complete_deferred_swap_work` calls
  `commit_swapped_parametrizer_partitions`, which clears `swap_pending`, publishes each
  `pending_transition` into `PartitionHoldingsRegistry`, starts partition maintenance, and announces
  `HandoffRelease::HoldEnded`, before starting the deferred processor units and materialized relay
  state tasks. If an earlier step fails, rollback drops the staged services without having claimed
  or forgotten any remote branch, and `restore_parametrizer_partition_services` re-registers any
  restored owner's active `PartitionHoldingsRegistry` entry (via `PartitionHoldingsRegistry::restore`
  without double-counting `keys_pending`) so lookups against an earlier transition continue without
  waiting for the failed change to be applied again.

A place request holds a shared stream slot while its partition claims the key. A processor's holder
answers a claim once the branch's last output is in the next relay, and a reingestor that reads that
relay may need such a slot before it makes room there. So the claims between partition owners and
the claims on a processor's or a relay's state travel as different requests, each on [stream
slots](interconnect.md#traffic-and-resource-isolation) the other cannot take.

A claim on a processor's state is never answered only after another such claim has found a slot. A
holder answers a release once the branch's last output is in the next relay, and that relay may be
full. The next processor makes room there as it takes input, but a unit that has parked its bound
takes none until one of its own claims is answered, or until another unit has [taken over a
key](#records-of-one-key-in-two-partitions) that it holds. With a slot for each release, the first
processor's releases could hold every slot and wait for the claim that finds none. So all releases of
processor keys that one node asks of another share one stream, a [joint
stream](interconnect.md#joint-streams), as does each forget that a claim or parked input waits for.
None of them waits for a slot of its own, and the holder's node takes up each one as it arrives. What
is left is the order of the graph, which has no loops: the last processor's releases wait for no
other processor's claim, and each one that ends makes room for the processor before it. Between two
units of one node the same steps take no slot at all.

The claims on a materialized relay's rows keep a slot each. Its state task answers a release from the
row it holds and a forget once its node has stored it, so neither waits for room in a relay or for
another claim. Finding and listing a processor's keys keeps a slot each too, since both are answered
from the unit's published holdings.

A new key that needs the room of another branch takes the turn as well, since a request that already
waits may be for that very branch. So a full partition serves both in the order they came.

A node that sees a branch leave its former partition before it sees the branch in the new one finds
it in no partition, although the branch goes on. What the node holds of it can be the only copy. So
the former partition keeps a key until the nodes that need to know its new partition do, and until
[the claimant's replicas have it](#a-forget-waits-for-the-claimants-replicas), and a node that still
hears of only half a move asks the partitions' owners before it drops anything.

A claimant has a key forgotten only once every follower within reach has its table and every replica
of the claimant has the branch. Where the count places the keys, every node that may keep state of
the key also has to have confirmed a table that names the key in its new partition. The applied
schedule names these nodes: they run a unit of the key's former or new partition, of a graph node
that keeps state per key. The former unit has the state until the new one claims it, and the new
unit of a materialized relay can have a row of the key before the key itself moves. Such a node
counts while it is out of reach as well, and while it runs no graph: it still has its state, and may
hear from the former partition first once it is back. Nobody else counts. An entry point and a unit
without state per key only read the tables. A replica reads none of them and follows what its unit's
owner saves. The parametrizer's own units keep the key's lifetime, which the claim itself moves.

The wait holds back the forget. The claim, the records that arrive in the key's new partition and
all other keys go on. The claimant looks again in each maintenance pass, and at once when a node is
back or when its replicas confirm the registry. No time limit ends the wait. It ends when the node
has confirmed the claimant's table, or when a newly applied schedule runs those units on other
nodes. The forget waits for these from then on. If a placement rule admits no other node, the units
stay where they are and the forget waits for that node to come back. The transition stays open for
its units in any case.

For an inherited key the forget waits only for the followers within reach and for the claimant's
replicas. Older records of such a key can still arrive in its former partition, which refuses them
from the release until it has forgotten the key (without waiting for replicas once the claimant's
own node has stored it). The route of the ingestor instance that read such a record takes one record
at a time, so everything it is handed later waits behind this one. A forget that waited for a node
out of reach would hold all of that up for as long.

A maintenance pass starts only once the owner has stored what it took over and every follower within
reach has its table. A replica that is behind holds up no pass. A step of a claim can fail, or end
with the request it belongs to, before every follower answered. The owner's record then shows who
has yet to confirm it, and the partition's next step or its maintenance brings them the complete
table.

So a node can still hear from the former partition that a branch left while none of its views names
the branch: any node that was out of reach of the claimant while an inherited key moved, and, where
the count places the keys, one that keeps no state of the key. For that case a view notes which
branches left its partition while the count changes:

- One that drained before it was removed. The former partition drains every key a claimant asks it
  to release.
- One that a complete table lacks although the table before it named the branch. The node missed how
  that one left.

Whether a noted branch still exists is unknown on the node, so its units keep what they hold of it.
The first look that comes upon one has the node ask the owners of all partitions of the change to
[confirm their tables](#branch-processor-state), in two rounds as well. A claimant has a branch in
its table before the former partition forgets it, so the answers bring the branch into a view unless
it has ended. The node then drops the notes it asked about, and every unit that follows one of these
partitions looks again. While an owner is away, the question waits for its return, and the units go
on with their other keys. A node that heard the whole move knows the branch from the claimant's
table. It drops the note as the branch leaves and asks nobody.

The notes are a part of the view. They name at most the branches that the view named before, and
none that its table names now. A later owner's table can still name a branch that this node took for
gone, and that ends the note. So the answers never end a note that was made after the node asked.
All notes end when the partition [leaves the transition](#the-end-of-a-transition). A unit that is
still in the transition then learns from the view only which branches exist, never that one ended.

A node that installs a later plan sets the views of the earlier one aside, and units it has yet to
replace still look there. A question about a branch noted in such a view stays open until the later
plan takes effect, which ends the view, or fails, which puts it back.

An owner that goes on from its stored registry does not know which of its branches a claimant took
over before. A claimant can still have it forget one that it never released itself, and an inherited
branch can also end there as idle, or to make room for another one. So such an owner tells its
followers that a branch outside its place drains before it tells them that the branch left, and they
note it like any other.

A branch that begins and moves while a node is away is in none of its views at any time, so no view
can note it. Only a unit that restored such a branch, or took its state while no table named it,
holds anything of it. That unit goes by the tables only once their owners [confirmed
them](#branch-processor-state).

A running unit can take such a branch over too, and then it alone has the branch's state once the
holder gave that up. Its partition has the branch in its table before the unit hears of it. So a node
whose view of that table does not name the branch has missed something. The unit finds that out just
before it asks the holder for the state (`Runtime::expect_taken_branch`):

- No view of the change tells of the branch. From then on nobody on the node lists the branches of
  the unit's partition before the node has looked for the branch in every partition it can be in.
  Where the count places the keys, those are the unit's own partition and the ones from which the
  change moves keys there. Where a transport places them, those are all partitions of the change.
  Their owners confirm their tables for that, in the two rounds that a noted branch takes, because a
  branch that moves between two answers of one round is in neither table. The search stays due when
  another owner takes one of these partitions over, whose first table tells no more of the branch.
  Whoever waits to list the branches takes part in the search, so the end of the unit leaves nobody
  waiting.
- Another partition's view still names the branch, or notes that it left. Whoever goes by the tables
  of the whole change finds the branch there. Only a [statement that changes state](#state-changes)
  goes by the table of the unit's own partition alone, and only where a transport places the keys. So
  that statement waits for the table's owner, and nobody else does.

An owner that was replaced settles no step of a claim once the store keeps the later owner's
registry, however many followers have its table. As the claimant it takes over no further key and has
none forgotten, because no stored registry names what it took over. So the former partition keeps each
key for the later owner to claim. As the holder it refuses, and the claimant asks the later owner.

A partition releases only a key it holds outside its place. An older record can confirm an inherited
key there after the claimant located it. The partition then answers that it holds nothing for the
claimant, as it would have if the claimant had looked later. So a released key counts as pending
until it is forgotten, and no partition leaves a transition while it keeps one. A released key does
not expire in the partition that released it, since the claimant counts its lifetime once it
admitted the key. A partition that released a key to one partition [releases it to no
other](#older-records-of-a-moved-key).

A claimant repeats a forget whose answer it never received. By then an older record may have begun a
new branch of the key there, so a partition forgets only a key it released or still holds outside its
place. The unit of a processor or of a materialized relay keeps what [its own partition goes on
with](#records-of-one-key-in-two-partitions).

What a processor's unit takes for an inherited key that its partition gave away would leave with the
forget. So while keys have to be looked up, the unit takes a message only if the table of its own
partition, or of the one entry points route the key to, still has the very branch that counts the
message. Otherwise it asks the owner of the latter. A message whose branch is gone from both goes
back to its source, which sends it again to wherever the key is by then.

Only the claimant's entry for the key remembers a forget it still owes. So a branch that was taken
over stays in the claimant until its former partition has forgotten it. Until then:

- It does not expire there.
- It makes no room for another key. A full claimant places that key all the same, and holds more than
  its share. The next new key or maintenance pass after the forget brings it back to its share.
- The record that asked for it finds it. A place request can fail after the claim, as when a follower
  does not answer, and its record then asks again.

A claimant brings its followers within reach up to date before it takes over another branch. So one
that does not answer leaves one branch waiting to be forgotten, and not one for every key that asks.
A replica that is behind holds up no takeover: a maintenance pass takes every key over first, and
their former partitions forget them once the replicas have the registry that names them. A node out
of reach that may keep state of the keys leaves every key waiting that is taken over meanwhile, at
most all that the former partitions held when the count changed.

So many branches can stay beyond the share: in the claimant those it took over, in the former
partition those it gave away. Nothing touches the latter any more, so they would be the first ones a
partition comes upon each time it makes room. The owner therefore takes a branch that a claim keeps
out of the order in which its branches leave, as soon as the branch is given away or due. Making room
and looking for idle branches go by that order alone, so they take no longer for the branches that
only wait. A record brings a waiting branch back into the order as the most recent one, and the end
of the claim as the first one to leave.

An owner that starts again, as after a restart or a move of its partition, goes on from a stored
registry. That names the branches alone, not what became of them in a claim. The partition's
replicas have confirmed nothing to this owner yet, so when a catalog names one of its keys it stores
the registry it was restored from once more as a new revision that they can confirm. When the next
epoch begins while the partition still owes forgets, an owner that stays on its server keeps the
notes of them, and of whom it gave a key to. Where the count places the keys, a node out of reach
can keep a claim open for long, so the owner makes up for it:

- Which of its keys another partition has yet to forget, it learns from the catalogs, since the
  former partitions still name them there. It notes the partition whose catalog named the key, and
  has the key forgotten as before. Until it went through the catalog of a former partition, every key
  it began with that lay there may be one of these. So none of them expires or makes room. A key that
  arrives meanwhile leaves for a newer one as ever.
- Which of its keys it gave away itself, no catalog tells. So it takes every key outside its place
  for given away until the transition ends. Such a key takes no room, makes none and does not count
  as a live branch here. Its new partition takes it over within its next maintenance pass, if it has
  not done so already.

Otherwise a full partition that starts again would end one branch for each key that is on its move:
a live one of its own, or the moving key itself.

The stored registry can also be older than the last forget that its partition confirmed. A replica's
copy is, when the partition's node is lost right after the forget, and so is what a host that lost
power still has. The owner that starts from it has a key again that the partition gave away and
forgot. It keeps the key like the others, and would keep it for good: its new partition is through
with its catalog and owes no forget.

So a claimant reads the catalog of a former partition again after it heard from that partition's
owner. Every owner sends its [complete table](#branch-processor-state) to all its followers as it
begins, whatever they have. Before a claimant reads a catalog, it notes which complete table or
answer of the owner reached its node last. A later one makes the catalog due again. That costs one
request for each time the owner was heard from, and nothing while its node is away. What the claimant
finds there is only to be forgotten: a key it holds, and also one that has ended in the claimant
since, which would begin there again otherwise. For an inherited key, a catalog names only keys that
a partition already gave away; any other leaves its former partition by `TTL`.

For that, the first catalog a claimant reads has to name every key the former partition will have for
it. A node builds the partitions of the new count before it goes by them. If it cannot install the
rest of the plan, it goes back to the partitions of the count before. Those take new keys until the
node applies the plan again. So a node refuses the catalog of a former partition until it has
installed the plan, and the claimant asks again in its next maintenance pass. A record that waits for
its key needs no catalog and is not held up by this.

A claimant reads the catalogs one after another. One that it cannot read, because the partition's
node is out of reach, keeps no key of the others from being taken over.

A claimant that left the transition has nobody left to ask, and the key leaves it like any other.

A materialized read of a key whose row may still lie in its holder reads the key's unit under the
current count, then the holder, then the current unit again. The holder's row is the value that was
current before the claim, so the read is ordered before the claim's first write; `REQUIRED SKIP`
and defaults apply only once all three reads miss.

#### Records of one key in two partitions

When a topic gets more partitions, a key's newer records go to one of its partitions while older ones
still wait in another. Both partitions of the parametrizer then read records of the key. The first
record that one of them reads after the change — carrying the partition's current epoch — decides
where the key's branch goes on, with everything Nervix remembers in it:

- **A newer record is first.** The new partition takes the branch over. An older record begins a
  branch of its own in the former partition, from nothing.
- **An older record is first.** The former partition keeps the branch. A newer record begins a branch
  of its own in the new partition, from nothing.

Output that a branch sends on its own timer after the change — such as a closing time window or a
WASM guest timeout — still carries the origin from the earlier epoch under which the branch last ran.
That output still runs in the former unit and still counts as branch activity, but only an origin of
the partition's current epoch confirms a key in the partition or in a processor or materialized relay
unit, and no activity report or late row replaces a stored origin with one from an earlier epoch.
Until a current-epoch record arrives, the former partition and its processor and materialized units
keep listing the branch for claimants, and the transition still ends once such a key expires.

A unit of a processor or a materialized relay cannot tell which case it is from the records it gets,
since one of them can overtake another on the way: a junction keeps a short record back until its
flush, and a long one fills the batch and leaves at once. Moving or dropping the key's state by that
order would leave neither branch with it. So a unit asks the published tables of the partitions where
the copy it holds belongs.

**Which branch a copy is of.** The tables name each branch by its lifetime, and a processor's state
belongs to one. A materialized row names no lifetime. It is of the branch from before the change
unless a record of the current epoch has reached it, which the origin of its key shows; a late row
from an earlier epoch never downgrades that stored origin. For both,
[the number of a lifetime](#the-lifetimes-of-a-branch-key) tells whether it began during the change.

**Input waits for the branch that moved on.** A unit has one place for the state of a key, so a new
branch of the key ends what lies there. When input of a key reaches a unit that still holds the key's
state for another partition, the unit therefore parks the input, as a claimant does. It has the unit
of the other partition claim the key now, because no record may ever reach that unit. The claim takes
its ordinary steps, and the parked input runs once the holder has forgotten the copy.

- **The request** (`partition_key_demand`) is answered at once. The claimant's unit then takes it in
  turn with the claim steps other units ask of it. How the claim goes, the holder sees in its own
  published holdings. So the request takes no place that the claim could need, and nothing waits for
  its answer but the task that sent it. The holder sends it again when the claimant's node ends or the
  unit moves to another one. Any number of them has the key claimed once. A claimant that has the key
  already asks for the forget once more.
- **The claimant's save.** In an ordinary claim, the holder forgets a row only once the claimant's
  replicas confirmed it, which otherwise takes until the claimant's next regular save and
  replication. While a holder's input waits, the claimant asks its checkpoint writer to save and
  offer the row promptly, then asks for the forget once its own node stored the row. The holder's
  published holdings keep the removed key pending until its assigned replicas confirm the later
  removal; the older input can continue after the local save.
- **The forget.** A processor's unit that parks as much input as it may takes no more, and the
  processor before it then finds no room. So while a holder's input waits, the claimant's forgets
  travel [with the releases](interconnect.md#traffic-and-resource-isolation) and wait behind none
  that only the end of the transition waits for.
- **The end of the wait.** It has no time limit. It also ends when no partition goes on with the
  copy's branch any more, for instance because that branch expired. The input then runs as it would
  if no other partition had ever had the key. A claim that [fails for
  good](#partition-transitions-and-key-claims) leaves the input parked, as it leaves the claimant's
  own. When every node stops at once, a node that the claim needs can be gone before the claim has
  ended. The holder then refuses the input and [saves the copy with the
  rest](shutdown.md#saving-what-the-node-holds), so the claimant can still take it after the
  restart.
- **A unit that is taken from its node.** A forced recovery can take the holder's unit from a node
  that still runs. The claimant then asks the unit's next owner to forget the key, and nobody tells
  the unit here. So [the swap that ends the unit](#the-holds-of-a-schedule-swap) ends the wait from
  its start on, and the unit refuses the input.
- **Refused input.** Its source sends it again, as after any failed delivery. A relay's materialized
  state and a `DETACHED` graph node take a record without holding its acknowledgement back, so
  nobody sends them such a record again.

**A holder keeps what belongs to its own partition or to another partition besides the claimant.**
The partition can have kept a key by an older record that is still on its way to the unit when a
claimant asks the unit for the key's state. After two rapid topic growths, a second partition can
also have taken the key's branch over while its record still waits in a junction, and a third
partition that began a fresh branch can overtake it and ask the first partition for the key. So
before a unit releases a copy or forgets one, it checks the published tables against the requesting
claimant:

- When its own partition goes on with the copy's branch, the unit answers that it holds nothing for
  the claimant and confirms the copy locally, and the claimant begins its own branch.
- When another partition besides the claimant goes on with the copy's branch (including when a
  former materialized row is claimed by a partition that does not go on with a branch from before the
  change while another partition does), the unit also answers that it holds nothing for that
  claimant and ignores its forget, but leaves the copy listed as misplaced so the partition that
  actually took the branch over can still locate and claim it.

A forget that comes late, because its first request failed or a quiesced backup [held it
back](#a-quiesced-backup-keeps-the-forgets-back), finds the key's new branch in the same way and
leaves it. The unit [confirms](#confirming-a-forget) such a forget no sooner than any other, since
its node can have stored only what was taken over, and a crash would bring that back.

A timer's record can bring a branch back into its unit too. The partition gave that branch away, and
the unit still forgets it.

**When a table is behind or unknown.** A partition answers a place request or a release only once
every running follower has its table, so a unit's node knows of either before a record or a claimant
acts on it. A follower that did not answer in time is the exception. So a claimant checks what it was
given before it installs it: unless its own partition names the branch, it reads the table of the
holder's partition from that partition's owner, and if the holder did not keep the branch, reads the
tables of the remaining partitions from their owners. When either the holder's partition or another
partition besides the claimant goes on with the copy's branch, the claimant leaves the branch with
the holder and starts its own fresh branch. Similarly, when a lookup for a processor or materialized
relay finds copies from multiple epochs, it skips sending lower-epoch forgets whenever another
partition goes on with a branch from before the change (or its table cannot be read), so even a
lagging holder cannot erase a copy belonging to another partition. A unit that has yet to see a
table it needs reads it from its owner as well, once for all the keys that wait in the unit. A table
that cannot be read is read again after `OWNERSHIP_HANDOFF_POLL_INTERVAL`. If every node stops and
a required table left with its owner, a claimant leaves the branch with the holder too, and refuses
the input that waits for it.

**Branches that ended.** A processor's unit ends the branches that its partition's table no longer
names. While records of a key can reach two partitions, it keeps a branch that the table of another
partition names, although its own table names a newer branch of the key.

**Reads.** Both partitions (or three after two rapid growths) can have a row of the key by now. A
record reads the row of its own partition. When published partition tables show that a record's own
partition began a fresh branch in the current epoch, it reads only a row written in its own
partition in that epoch and never observes another partition's held row; conversely, a partition
going on with a branch from before the change ignores rows written in the current epoch by another
partition's branch so it still finds its held row before claiming it. While only one partition holds
a row and no table excludes it, a record finds that one.

A key can lie in more than two units after two growths within one `TTL`. When the first growth left
the key active in both its former partition and its new partition, both copies carry the same
partition epoch. A lookup in a third partition (`locate_partition_key`) still selects one copy at
once without waiting for a branch to expire: each holding unit reports both the copy's origin and
its same-epoch **standing** (`InheritedCopyStanding`: `Claimed > Begun > Retained`), and the lookup
orders candidates by `(current, epoch, standing, unit)`:

- For a parametrizer partition and its processors, `inherited_copy_standing` derives the standing
  from the branch's origin epoch, its lifetime number (`EpochLifetimes`) and the optional epoch in
  which that unit claimed the branch (`claimed_in`, persisted in the branch lifecycle checkpoint and
  carried across handoffs): a copy claimed in its origin's epoch is `Claimed`, a copy whose lifetime
  began in its origin's epoch is `Begun`, and a copy confirmed in place from an earlier epoch is
  `Retained`.
- For a materialized relay, each resident row carries its `InheritedCopyStanding` (persisted in
  sealed snapshots): a newly created row begins as `Begun`, installing a claimed row promotes its
  standing to `Claimed`, and rebinding an existing row's origin to a higher epoch updates its
  standing to `Retained`.

In both split orders after a first growth — whether the new partition claimed the branch first
(`Claimed > Begun`) or the former partition retained it first (`Begun > Retained`) — the third
partition continues from the new-partitioning branch of the first growth. The non-winning copy enters
`LocatedKey.outdated` and is forgotten before the winning holder once the claimant and its replicas
hold the chosen copy, unless a record of the new epoch has already confirmed that copy in place.

Nothing merges the two branches of a key afterwards. Each expires by `TTL` in its own partition.

#### Claims During A WASM Reset

A WASM state reset of every branch can meet a claim between any two of its steps. The reset does not
wait for the claim, and the key still starts with a fresh guest once the reset succeeded:

- **The claimant's unit takes no covered key in** while the reset replaces its guests. A claim's
  report [waits beside the unit's loop](#what-waits-for-a-wasm-reset) until the unit has committed or
  aborted the reset. A branch that was already built for the key is dropped, and one whose build waits
  for capacity is not built any further: both opened the state the reset replaces, and hold or await
  memory the reset itself may need. The branch is built again then, from what the node keeps for the
  key by that time.
- **The holder's unit gives no covered key away** in the same span. It refuses a release and a forget
  as not ready, and publishes its holdings once the reset let go of its branches. That publication is
  what the refused claimant waits for.
- **Guest state goes on only in its own lifetime.** [Each unit counts generations for
  itself](./wasm-state.md#generations), so the claimant never compares the released generation with its
  own. It compares it with the one that its node's installed revision names for the holder's unit:
  - The same one goes on in the claimant, under the generation that revision names there.
  - An earlier one was replaced since, and the claimant asks the holder for the release again. After a
    reset the holder has nothing left to release, and the key's guest begins afresh. After a forced
    recovery its next owner releases what it recovered. The same happens when the holder's node
    refuses the fetch, because it knows of the new lifetime first.
  - A later one comes from a schedule that only the holder's node has applied so far. The step waits
    until the claimant's node goes on applying it.

  A node publishes a schedule's generations unit by unit, and installs its revision after all of them.
  A claimant whose published generation is not the one the installed revision names is in between, and
  waits as well. State from before the reset would otherwise go on in the lifetime the reset begins.

A branch the reset is replacing keeps its place in its unit, so a lifecycle, a checkpoint and a
handoff go on naming it. What its partition decided about it meanwhile, its end for example, follows
once the unit has committed or aborted the reset.

`shuttle_a_claimed_branchs_build_gives_way_to_a_reset_and_is_asked_for_again`,
`shuttle_a_release_refused_during_a_reset_is_answered_once_the_reset_let_go` and
`shuttle_a_claim_step_waits_for_its_own_node_to_apply_a_reset` race the three waits with the reset.
`shuttle_state_from_before_a_reset_never_goes_on_in_the_lifetime_the_reset_begins` races the
comparison with the node that applies it.

#### Keys whose records never arrive

A record starts a processor's claim. A key whose records all stop before the processor, at a filter
for example, would neither be claimed nor expire. The unit that holds such a key offers it to the
unit the current count places it in:

1. **When a key is offered.** The holder offers a key only while the partition table of the current
   count names a living branch of it, which means it is in use. A key nobody uses leaves the table
   by `TTL` and expires in its holder without moving, and the key of a branch that
   [drains](#what-a-branch-has-in-motion) takes no record any more. So the holder waits for one
   `TTL` of domain time since its first expiry scan, plus one more scan, and then offers after each
   scan. Under an inherited count a table that names the key with an origin of the current epoch
   proves that a record showed its partition, and the holder offers from its first scan on. The
   holder itself can be that partition: the offer then makes it confirm the key and tell older
   copies to forget it. When [records of the key reached two
   partitions](#records-of-one-key-in-two-partitions), the tables of both name it, and the offer
   goes to the one that goes on with the branch the holder has. The task that makes the offers asks
   the holder's own loop, which alone knows that branch's lifetime.
   After each scan the holder first asks the owner of the partition it would offer to, once for all
   the keys that partition's table names by then. An owner answers no question while it tells its
   followers about a key, so by then every node knows the key, or gets the complete table with the
   owner's answer to its next question. The unit that takes a key over can therefore run on any node
   afterwards. None of them has a confirmed table that lacks the key's branch, for which the unit
   [would end it](#branch-processor-state). The keys of an owner that does not answer wait for a
   later scan.
2. **One at a time.** The units of one node and domain share one turn, held from before an offer is
   sent until it ends. The claims that offers start are bounded by the nodes that hold keys. The
   offers walk the holder's published holdings in fingerprint order.
3. **What the claimant does.** It takes an offer as its own work, counted before it reads whether it
   is frozen, paused, gated or in a WASM state reset. In each of those it declines. A drain
   or a backup's cut therefore either waits for an offered claim or keeps it from starting. The claim
   takes the ordinary steps, except that it asks for a release *at rest*. The holder refuses that
   release at once while the branch has work or another step holds it, so nothing waits for it. The
   claimed branch's build never holds the unit's input either.
4. **When a record arrives meanwhile.** It parks behind the claim in flight, as behind any other. If
   the offered claim fails, the parked record starts an ordinary claim at once. A step of an offered
   claim is taken once and never waits for what could end its failure, so an unready holder holds up
   neither the other offers nor a drain. Only a request of the step whose connection breaks is sent
   again, once a connection to the holder can carry it, as every claim's is.
   Without a record the claimant drops the claim, and the holder offers the key after a later scan.
5. **Forgetting.** The claimant answers that the holder keeps its copy. A round that kept a key is
   followed by one more round at once. The first repeated offer makes the claimant store its
   lifecycle, once for every key it took over. It answers *forget* only when a stored lifecycle
   names the key and [each of its replicas has the
   key](#a-forget-waits-for-the-claimants-replicas). While the claimant's node copies a paused
   domain for a backup, that answer waits for the end of the pause, as the forget of every other
   claim does. A claimant that ends during the wait answers nothing, and the holder keeps the key.
   At the end of the round the holder forgets every key it was told to, with as few requests as
   their size allows, because each request has it store its lifecycle once ([Confirming a
   forget](#confirming-a-forget)). A crash before that brings the keys back, and the holder offers
   them again.

A WASM state reset gives up the offered claims in flight as it reaches their unit. The keys stay in
their holders, where the reset covers them too, and are offered again.

`shuttle_an_offered_keys_holder_forgets_it_only_after_a_stored_lifecycle_names_it` races a repeated
offer with a record of the key and the save of the unit's lifecycle.

A key that never reappears expires by TTL, and its state leaves the unit that holds it. The
parametrizer's partition that still holds the key's lifetime receives none of the key's new records,
so it cannot tell whether the key is idle:

- Where the count decides a key's place, the key does not expire in its former partition. The new one
  takes over every key its catalog names, with or without a record, and expires it there.
- An inherited key counts as pending until input of the current epoch confirms where it lies. While
  none arrives, no partition claims it either, so only its expiry lets the transition settle, and it
  expires where it is held. A claim that such input began can end before the claimant has the key.
  The partition that released the key then names it in its catalog, for that claimant alone, whose
  next maintenance pass takes it over. An expiry scan passes over the keys a partition holds outside
  their place while a record of one may still be on its way:
  - Until one TTL has passed since the partition's first scan in the transition. The reader of a new
    external partition may only be starting, so an idle time that began before the change shows
    nothing. An owner built again, as after a restart or a move, counts from its own first scan.
  - If a claimant took one of them over since the scan before. An entry point places one key after
    another, and each may have to be claimed first, so a record can wait behind other keys. Every key
    leaves once, so this ends.

  A record that arrives after its key expired begins the key afresh, as it does without a transition.

#### Between Giving A Branch Away And Handing It Over

A window processor or a WASM processor starts results on its own timer, without a new record of its
branch arriving. Between the moment its partition's branch table gives a key away (`draining`, then
removed) and the moment the new partition's unit claims the branch, the former partition's unit must
neither emit a timed result into a partition that no longer names the key nor wait up to an entire
branch expiration scan or `TTL` before the branch moves:

1. **The moved timed branch rests immediately.** Whenever a timed processor unit
   (`ModelKind::starts_results_in_time()`, i.e. `WindowProcessor` or `WasmProcessor`) in an
   inherited partition transition sees that its own partition's table no longer holds a live
   branch's incarnation non-draining (`GivenAway`, `Nothing`, or a different incarnation), the unit
   supervisor sets the branch's per-branch rest signal on `BranchCourse`. While resting on a running
   unit, the branch's effective course is `UnitCourse::HandedOver`: its timers stop, it emits no due
   results, and during `ProcessorBranchStopMode::Handoff` (when the new unit claims it) its
   finalizing flush leaves due window results and host-scheduled WASM timeouts intact inside the
   transferred state. For a WASM processor, host-scheduled timeouts (`nervix_timeout_after_nanos`)
   are persisted in the branch's saved state envelope so the new unit schedules and fires them on
   the domain clock without waiting for another customer record.
2. **Pre-timer read-only check closes cross-node table lag.** Right before firing a due window or
   WASM timer during an inherited partition transition, the branch task refreshes its own
   partition's branch table read-only (`refresh_branch_partition_view`, never
   `report_branch_activity`). If its own partition already gave the incarnation away, the branch
   rests locally and does not emit.
3. **Prompt handover without waiting for an expiration scan.** As soon as the unit supervisor rests
   a moved timed branch in an inherited transition, it starts at most one prompt handover
   (`KeyHandover::hand_over_moved_branch`) when the branch is being given away, placed elsewhere,
   or could sit behind a stale follower table view. That task waits through any in-flight
   `GivenAway` drain, refreshes peer tables once if cached follower views still appear empty, and
   sends `PartitionKeyDemandRequest` to the new partition's unit so the new unit claims and resumes
   the branch immediately. Once the prompt handover finishes without moving the branch (for example
   because the branch expired everywhere), it marks the branch checked so normal stale-branch
   removal ends it cleanly. Non-timed processors (`Deduplicator`, materialized `Relay`) keep
   ordinary record- and scan-driven handover.
4. **In-flight former-origin results are still followed.** If a timed branch legitimately emitted a
   result right before its partition gave the key away, that batch still carries the former epoch's
   origin when it reaches a downstream processor unit. When `follow_owner` finds that the former
   partition no longer names the key during a transition, it resolves the moved pre-transition
   incarnation in the partition that now holds it (`moved_branch_for_former_origin`) rather than
   refusing the batch as `BatchBranch::Ended`. Downstream activity reports carrying an older epoch
   never downgrade a branch's recorded `inherited_origin` from a newer epoch back to an earlier one,
   so confirmed unmoved keys remain settled and the partition-count change still ends.

`release_branch` also marks a timed branch resting before stopping it via
`hand_off_processor_branch` (restoring the prior state if an `AtRest` handoff declines), so a
window or WASM timeout that falls due while its branch is being released either emitted before the
release captured state or stays in the released state for the new partition's unit to emit once.
The registered Shuttle check
`shuttle_a_result_due_while_its_branch_is_released_for_a_partition_move_leaves_once` in
`src/runtime/processor_branch_handover_tests.rs` explores this race across the production branch
loop, per-branch rest watch, own-partition pre-timer check, `hand_off_processor_branch`, and
successor restore while the unit remains on `UnitCourse::RunsOn`.

#### A Forget Waits For The Claimant's Replicas

As long as a replica of the claiming unit lacks a key, the holder's copy can be the only one on
another server. If the holder forgot the key then and the claimant's server was lost for good, the
key's state would be gone, although the cluster keeps replicas. So the claimant asks for the forget
only once every replica that the committed schedule gives its unit has confirmed two things: a
checkpoint of the unit that names the key, and the key's state as the claimant took it over, or
later. A replica can still have the state that the key left in this unit when it moved away earlier.
That one never counts, because [the state that comes back gets a greater
number](#checkpoint-replication). The key's records do not wait for this. They run as soon as the
claimant's own node has stored the key.

- **A processor's unit** waits for its lifecycle, from the revision on that named the key first, and
  for a copy of the branch's state. A branch in use publishes newer copies all the time, so the unit
  waits for the one the branch started from there, which is at least as new as the claimed one. A
  branch that had no state then needs the lifecycle alone. Where the unit's branches keep no state
  that replicas copy, as those of a junction, nothing of a branch is lost with the unit, and it asks
  at once. Each key claimed for a record waits on a task of its own, so a key whose copy takes long
  holds up no other. A unit that restarted waits for all the keys it still owes on one task, which
  asks for the ones its replicas have together. So does a unit that took keys over [by
  offers](#keys-whose-records-never-arrive), once its stored lifecycle names them. An offer itself
  waits for no replica, because the holder's node offers no other key of the domain meanwhile: while
  a replica lacks the key, the holder is told to keep its copy.
- **A materialized relay's unit** waits for the revision of its rows that holds the claimed one. The
  rows that one save stored share this wait and its requests.
- **A partition of the parametrizer** waits for the revision of its registry that names the key, but
  never in place: a record can wait for the claim, and a backup needs the turn the claim holds. So
  the partition looks once. If a replica lacks the registry, the partition goes on owing the forget.
  Its maintenance waits for the replicas beside its ticks and asks as soon as they have the
  registry.

The wait follows the schedule. A replica that takes the place of another one has to confirm the key
itself. Right before each request the claimant looks at its unit's replicas once more, and waits
again if the unit has got another one. A replica that lives but is slow costs time only: the holder
keeps the key meanwhile, and the count change ends that much later. A node that is lost for good
leaves the assignment with the next schedule, whether another one can take its place or not, so the
wait never hangs on it.

A claimed branch can end while its forget still waits. The claimant then asks nobody: once no
partition names the branch any more, the holder drops it by itself. If a step of the unit gives the
branch another state, as a WASM reset does, the wait goes on for that one.

The end of the unit's moves ends the wait, and the holder keeps the key. Whoever runs the unit next
finds it in the holder's catalog. A unit that has the key waits for its replicas anew, because it
does not know what they confirmed to the run before it. For that it gives its lifecycle a new
revision as it starts, although nothing changed, and offers it to them at once. After a planned move
they would hear of none otherwise, as long as the unit is quiet: the node the unit left had told
them of the lifecycle the move brought. A unit promoted without the key claims it from the holder,
as the unit before it did. A replica can also have the list that names the key and no copy of the
key's state, or only [one from an earlier time](#copies-a-key-left-behind) the unit had the key. The
unit promoted from it [leaves such a key out of its
list](./shutdown.md#when-the-former-owner-is-gone) instead of beginning it empty or going on from
the older state, and so claims it as well.

A server the cluster took for lost can still run and reach the holder, without knowing that its unit
has a new owner. A holder forgets a key for whoever asks in the current epoch. What holds such a
former owner back is this wait together with forced recovery's unit-boundary confirmation hold:
before the recovery reads even the first lifecycle copy, the destination and every live source
replica finish in-flight acknowledgements and hold back further confirmations to the former owner
until the preparation is discarded or the new schedule is installed, and once the schedule names the
next owner the replicas follow that one and confirm nothing more to the former one. What the
claimant's replicas confirmed before the hold began is in the copies the recovery selects, because a
recovery reads stored copies and a replica [has a copy on its
disk](./shutdown.md#how-copies-reach-the-replicas) before it confirms it. So a key forgotten on
their confirmation is never missing from the promoted unit. For a materialized relay the key is the
row itself: its replica stores the rows and forces them to disk, takes them into memory and only
then confirms them.

**Without replicas** the claimant asks once its own node has stored the key. Then the key is on that
one server alone, like everything else its unit keeps, and is lost with it. Nor does anything hold a
former owner back then: it can have a key forgotten that the unit's next owner has yet to claim.

Each of the three claimants waits for its own replicas alone. So a processor's holder can have
forgotten a key that no replica of the parametrizer's partition has yet. If the partition's server
is lost for good then, the partition's next owner starts without the key. The processor's unit has
the only copy of the key's state by now. It keeps the branch, because the table of the key's former
partition [still names it](#branch-processor-state), until the next owner has taken the key over
again.

The wait costs messages only where keys move. The claimant marks the branch in the catalog its
replicas read, which its next paced offer tells them, and [each acknowledges its
copy](#what-a-replica-already-holds). No state is copied twice. The holder keeps a moved key about
one to two publication intervals longer.

`shuttle_a_replica_that_has_a_claimed_branch_already_ends_the_wait_for_it`,
`shuttle_a_replica_in_the_place_of_a_lost_one_ends_the_wait_for_a_claimed_branch` and
`shuttle_a_branch_given_another_state_ends_the_wait_for_its_replicas` race the wait with what can
end it. `shuttle_a_look_at_the_replicas_never_takes_back_what_a_wait_asks_them` races it with the
answer to an offer of the same key while the schedule replaces a replica. The scenario `A key whose
new partition is lost for good before a replica has the key goes on from its former partition` stops
the server of a partition that has just taken keys over, for all three claimants. `A key keeps its
state when only the server that lists it is lost for good before a replica has the list` stops the
server of the parametrizer's partition alone. `Every materialized row that moved to a new partition
is still there when the partition's only owner is lost for good` stops the server of a relay's
partition once the former partitions have forgotten the rows it took over, long before the regular
save of its replica. The external chaos scenario [moved-branch](./cluster-chaos.md#moved-branch)
does the first on the packaged image with `--fault claimant-loss` and the last with
`--fault row-claimant-loss`, and removes the server's volume as well. The wait is asynchronous, so
Deloxide does not observe it.

#### Several Copies Of An Inherited Key

A topic can grow again before a key's move is over. The key then moves on from the unit it had just
reached, while the one before still has a copy. A claimant finds all of them and takes the newest.
It has the older ones forgotten as well, and each of them waits for its replicas too: the claimant
and the unit with the newest copy can share a server, and then an older copy may be the only one
elsewhere. The oldest is forgotten first and the newest last, one after another. So whoever looks
for the key never finds an outdated copy without the newest beside it. If one copy cannot be
forgotten for good, the newer ones stay as well.

The newest copy can be gone by the time it is asked for. The claimant then goes on with the next
newest one. If the branch had ended meanwhile, this brings back nothing of it: a processor's
dispatch ends a branch whose lifetime the parametrizer's partition does not name before it gives it
a record, and a relay drops the row of a key that no partition names.

A key can also come back to a unit that gave it away and still has its own older copy. A processor's
unit fetches the newest copy first, ends its own branch then, and starts the claimed one. A relay's
unit puts the claimed row in the place of its own.

Until the last older row in another unit is gone, the relay's record remembers that one is left. A
statement that [changes the record](#state-changes) waits until then. Once a `DELETE` had removed the
record here, a read would show the older one there.

A partition of the parametrizer remembers with the branch every partition that still has a copy of
it. A partition that gave the branch on while it still owed such a forget has the older copy
forgotten first, and only then drops its own. If the branch goes back to a partition that was still
to forget it, that forget is no longer owed: whoever asks for a branch has no copy of it.

#### Older Records Of A Moved Key

When a topic grew, the external partition a key left can still hold older records of the key. As
long as the key's former partition keeps the branch it gave away, it cannot begin another one for
such a record, so it refuses the record. A reader hands over one record after another, so everything
behind this one waits with it. None of them may wait for the claimant's replicas. So the former
partition asks the partition it gave the key to whether that one has it by now:

- If it does, and its followers know, the former partition drops its own copy at once. The older
  record then begins a branch of its own there, as it would after the forget.
- If it does not, the entry point asks again after `OWNERSHIP_HANDOFF_POLL_INTERVAL`. The claim can
  also have ended before it was done, and then nobody takes the key over any more. So a new
  partition that is claiming nothing when it is asked reads the catalogs again, and takes the key
  over from there.

This gives up a copy before the claimant's replicas have theirs. If the new partition's server is
lost for good in that moment, the key begins anew. Only a key with older records still to be read is
exposed like this, and only until the replicas have a registry that names it.

A record of the same key can also arrive in a third partition, when a producer spreads one key over
several external partitions. That partition would take the branch over from the former one, and the
branch would then go on in two places. So a partition that gave a key to one partition names that
one to every other that asks. The asker puts the question above to it, and once the answer is yes,
it begins a branch of its own. The former partition persists whom it gave each draining key to in its
lifecycle checkpoint before answering `Release`, so even if its server restarts, moves, or fails
over before the forget arrives, the key stays draining and given to that claimant: neither an older
record nor a third partition can take the moved lifetime back.

The units of processors and relays give a key's state to whichever partition's unit asks. When
records of one key arrive in several external partitions side by side, its state can therefore reach
a unit whose partition began a branch of its own, and end there. [Branch Ownership
24](https://app.clickup.com/t/1k5v1m79ah9) keeps the state in that case.

`shuttle_an_older_record_gets_its_branch_whatever_becomes_of_the_claim_of_its_key` and
`shuttle_a_branch_goes_on_in_one_partition_although_two_ask_for_it` race the records, the claims and
the maintenance of two and of three partitions. The scenario `A record a grown topic's former
partition still has of a moved key passes although no replica has the key` reads such a record from
a real broker.

#### A Quiesced Backup Keeps The Forgets Back

A quiesced backup copies every node's state, and each node copies its own in its own time. If a node
copied before it took a key over, and the key's holder copied after it forgot the key, neither copy
would have the key. So a node begins no forget from the moment it begins its copy until the domain
leaves the pause. A forget begun before that moment goes on, also when a failed request has to be
sent again: its key was stored on the node before the copy began, so the node's own copy has the key.
Any other key is still in its holder when the holder copies. The coordinator resumes the domain only
after every copy ended or the cut failed, so no copy is taken without the hold. [Keys That Move
During The Cut](./backup-and-restore-architecture.md#keys-that-move-during-the-cut) gives the
backup's side.

The hold is a mark in the domain clock's publication, which the node sets once per pause, before it
saves anything for the copy. No node tells another. A unit reads the mark without a lock before it
begins a forget:

- **A partition of the parametrizer** begins no maintenance pass during the hold and ends a running
  one after the key in hand. It still takes a key over for a record that asks, as a processor's timer
  can cause, answers the record, and goes on owing the forget. The end of the hold wakes its
  maintenance at once, and leaves its next regular pass where it was.
- **A materialized relay's unit** begins no claim that no record waits for, and finishes those under
  way. It keeps a list of the rows whose holders it has yet to ask, and no task waits for any of
  them, so a hold costs no memory for each row that moves. Only the rows that its replicas were
  offered before the hold began are off that list: one task for each request waits for the replicas
  and then for the end of the hold. That end wakes the unit's state task as well, which asks for the
  forgets it owes and goes on with the claims.
- **A processor's unit** claims only keys that a record waits for, and goes on doing so. The task
  that asks for the forget waits for the unit's replicas and then for the end of the hold, before it
  builds its request.

A unit that ends during the hold leaves the keys with their holders, as after any failure between the
steps, and whoever runs the unit next settles them.

Once the domain runs again, an older record can reach the former unit of an inherited key before the
held-back forget does. The record then [waits there](#records-of-one-key-in-two-partitions) until the
unit has forgotten the key.

An outdated copy of an inherited key stays like the newest one, since [every forget
waits](#several-copies-of-an-inherited-key) in the same way. The backup can then hold several copies
of one key, and a restore goes on from the newest.

The mark begins with the copy and not with the pause. During the drain before the copies, a former
partition may refuse [an older record](#older-records-of-a-moved-key) of an inherited key until the
key's new partition has it, and that record is part of what the drain waits for. Under the mark the
new partition says that it does not have the key yet, whether it does or not, because the former
one's node may still have to copy the key. A cut `WITHOUT PAUSE` and an alteration's pause set no
mark.

The end of the pause removes the mark, whatever follows: a resume, a stop, or the end of the domain
on this node. A node that learns of the end of one pause only together with the next one keeps the
mark until that next pause ends. Holding longer than needed delays a forget and loses nothing.

`shuttle_a_key_taken_over_around_a_pause_is_in_one_of_the_two_copies` and
`shuttle_a_key_demanded_around_a_pause_is_in_one_of_the_two_copies` race a takeover, begun by the
maintenance or by a record, against the pause and the copies of both partitions. They copy the
former partition once more after the takeover went as far as the hold lets it, which is what a slow
node does. Either copy of it and the copy of the claimant have two keys between them: the one the
takeover moves, and one whose forget the claimant still owes since before it restarted. A claimant
goes through its table in the order of the table's hash seed. The model fixes that seed, so that two
runs of one schedule go the same way.
`shuttle_a_row_taken_over_around_a_pause_is_in_one_of_the_two_copies` does the same with two rows of
a materialized relay, one of which a record waits for.

#### The End Of A Transition

While a transition lasts the leader reads every unit's holdings and, once no unit holds or claims a
key, commits the retired epoch. No unit gains a key outside its partition after that read, so a
claim started later finds no state. No forget waits for its save then either, since a key counts as
held until its holder has stored that it is gone. Every node then ends the transition in place, as a
dynamic schedule update that neither gates a relay nor stops a task that keeps its unit: each such
unit's supervisor or state task drops its claims, withdraws its holdings and refuses later claim
steps as not ready. A key no unit holds begins where its input waits, so a processor's unit then
opens the branches of that input, and a state task applies the batches it parked in arrival order.
Each holding unit, which holds nothing, ends with its placement tasks. A count change while a
transition lasts is refused, so a direct parametrizer's key has exactly one unit that may hold it
outside its partition. An inherited key [can lie in several](#several-copies-of-an-inherited-key),
and a claim takes its newest copy.

The owner of each parametrizer partition the revision keeps drops at once everything it kept for the
transition: how the previous count placed keys, its holdings and its claim catalog. It goes on with
its registry, table and maintenance as an owner that never was in one, so it places a new key without
asking another partition. Nodes end a transition one after another, and a claimant on a node that has
yet to may still ask such an owner. It answers that it holds nothing for the claimant, since a
refusal would hold back the claimant's record. A partition that only the previous count had leaves
the installed services, and answers those claimants until the cluster activates the revision.
`shuttle_a_partition_leaving_its_transition_never_refuses_a_late_claimant` and
`shuttle_a_partition_set_aside_by_a_retirement_never_refuses_a_late_claimant` race each end against
every step of such a claimant.

The views of the partitions leave the transition too, and with it goes what they noted of the
branches that left. Every branch is in its own partition by then, and that partition's owner has it
in its table. A node can still know of a branch only from another partition's view: from a note
there, or because it missed how the branch left. So before the first view leaves, each of them
counts as one that may lack a branch. Nobody on the node lists or changes a partition's branches
before the partition's owner has confirmed its table once more. A page or a statement that waits for
that asks the owner itself. A search that still waits for the owner of another partition ends with
the transition, since that one has nothing more to say about the branch.

Inherited parametrizers commit the observed external set, grouping, epoch and instance placement as
one schedule. The leader captures the source configurations and its tenure before observing the
broker; consensus refuses a publication whose captured inputs or tenure no longer apply. Unknown
discovery starts no partition units. Count disagreement suspends the constructing readers and
reports their partition observation failure. A suspended unit runs no entry point, so the handoff
that regroups it captures, beside its offsets, the branch lifecycle a start of the unit would
restore, without consuming a copy a transfer left for that start; agreement then publishes the next
epoch without a running reader to checkpoint. A successful topology change uses the entity swap and
offset-transfer path rather than rebuilding the domain. Before publication the cluster entity gate
suspends intake, drains admitted roots and demanded-key claims, and freezes each moved unit's native
handoff cut. Captured inputs, placement eligibility and leader tenure are revalidated after
preparation. The gate stays held through cluster-wide schedule installation and ownership
activation; cancellation delegates release and preparation cleanup to the existing gate and handoff
owners. Idle retained keys do not hold the drain. Kafka observation uses the leader's configured
inspection cadence. The production-owner check
`shuttle_partition_observation_and_instance_assignment_publish_one_epoch` races two publishers and
reads the resulting set, grouping, epoch and assignment together.

An inherited key carries an immutable external coordinate, observed epoch and actual unit while
its fingerprint continues to identify its fields. Replacing the registry's key witness preserves
the slot's incarnation, activity and retention rank; previously captured keys retain their original
origin. A later topology change may arrive before the preceding key moves finish, so claims read
the current and retained holding units, choose the newest origin witness and refuse an ambiguous
equal-epoch copy. Materialized reads bind those publications at installation. Restores retain the
captured topology, epochs, holding units and intake units before discovery resumes, and checkpoint
inspection and WASM lifetimes use the actual unit rather than hashing inherited fields.

A Kafka consumer group may discover a new partition before the parametrizer commits it. The
inherited reader holds one unadmitted position, pauses that partition and restores its exact unread
offset through the bounded control owner. It waits for the broker to confirm that offset before
ending the reader, so a replacement using `START AT LATEST` cannot skip the retained record. The
native mock-broker regression exercises both acknowledgement and driver-cadence policies.
Domain-offset readers instead assign only the partitions in their committed set; regrouping
transfers their authoritative next offsets before replacement readers consume.

The registered `scenario.inherited-*` and `stress.inherited-*` workload families cover Kafka and
Pulsar reader lifecycles, growth, regrouping, shared readers, count agreement and topology restore
beside their existing tracked lifecycle, offset and installation locks. The restore family also
enters the restore-stress selection. Broker I/O, async discovery and immutable origin publication
remain outside Deloxide's lock detector; real-broker scenarios, the publication Shuttle check and
the registered representation properties provide their complementary evidence.

### Settling an installed claim

Once a processor claimant has started a claimed key's branch, only its stored lifecycle is missing.
Until a stored lifecycle names the key, the key's input stays in the relays unread, input that
arrives meanwhile included, and the holder keeps the key. A crash before then brings the unit back
without the key. The key's next input claims it again, and the holder's copy replaces the one the
claimant had stored, so the effect of any input that had run would be lost with it. A crash after
then restores the key here with everything its branch stored.

That holds for a claimant whose server crashes and starts again on the same node. Two other failures
end differently:

- **The claimant's host loses power.** The save is buffered, as every save of a lifecycle is, so the
  host can come back with an older lifecycle after the holder forgot the key. The key's branch then
  begins with the key's next input and goes on from the checkpoint the claimant stored for it.
- **The claimant's node is lost for good.** The lifecycle is stored on that node alone at first, and
  its replicas fetch it and the claimed state afterwards, on their own cadence. The holder keeps its
  copy [until all of them have both](#a-forget-waits-for-the-claimants-replicas). So the key goes on
  from a replica, or the unit's next owner claims it from the holder again. What the key's input did
  at the claimant meanwhile is then lost, as the newest changes of any branch are that no replica
  has yet.

The save runs on a task of its own, so that even a large lifecycle does not hold back the unit's
reads and commands. The unit's other branches go on reading their input, and the unit takes up one
more key while the save is missing. One save runs at a time. It covers every claim that installed
before it started, and a claim that installs while it runs waits for the next one. The save takes
its working set against the node's total as Quiesce work. A save that fails is reported
and not repeated: its claims wait for the unit's next periodic snapshot, or for the save of a claim
that installs before that. A lifecycle that exceeds the node's Quiesce admission limit cannot be
saved this way, so the unit's own snapshot, which takes no charge, falls due at once and stores it.

The save puts the lifecycle in the node's memory before it writes the store. A unit started again in
the same process goes on from the lifecycle in memory, so that one must never be older than the
stored one. For a claim the save itself announces nothing: the unit's periodic snapshot and its
paced offers publish the lifecycle to the replicas on their own cadence. A replica that asks in
between gets it, because the replicas take the claimed key's state only once a lifecycle names the
key. The wait for the replicas, which begins after the save, marks the claimed branch in the unit's
[catalog](#replica-catch-up), and the offer of that change has the replicas ask within one
publication interval. After a save for a forget that settles a claim, no such change is sure to
follow, so that save [asks for the offer itself](#confirming-a-forget). A snapshot, an offer or a
[save on request](#saves-on-request) that stores a lifecycle naming the key settles its claim just
as well. A running WASM reset holds the save back, as it does the snapshots.

A later history of the same owner can begin while the save waits for its place. The lifecycle the
node holds goes on into that history, and the one the save brings follows it there. Left in the
earlier history, it would lose to the lifecycle before it. The history can also begin while the
store writes. The lifecycle held before the save may have gone on into it and been stored there
already, for a replica that asked or for a backup, and a crash would bring that one back. So once it
has written, the save looks at the unit's history again, and it ends only after the store keeps the
newest lifecycle of the unit in the history the unit is in then. The store can also keep another
lifecycle instead of the save's. A later one of the same unit names the claimed keys too and settles
their claims. One of a later owner settles nothing: that owner never learned of the claims, so their
holders keep the keys.

The unit ends the branches that [no table names](#branch-processor-state), but not the branch of a
claim that still waits. A node can miss a publication of that table, and ending the branch would
lose the state the claim has just brought. Before the branch takes the key's first input, it has a
table that does not name the key read again from the partition's owner, and the unit then compares
the branch as well.

The end of the unit gives up a save that still waits for its place and waits for one that writes.
The unit then stores its lifecycle itself, and the branches of the claims it had installed run the
input that waits for them with the rest of the unit's work in motion, before they stop or are handed
over. The unit asks its partition's owner nothing for this, because a domain's teardown takes the
execution, which names the owner, out of the node before the units end. It goes by its node's table
instead. The input of a claim whose branch that table does not name stays in the relays. So does
that of a claim still in flight, since the key's state lies in its holder, and so does that of every
installed claim when the lifecycle cannot be stored: a stop does not wait for a failing store. The
unit that follows this one finds that input there. When none follows, it is refused with the unit's
registration.

A unit that ended after that save, and before the holder was told to forget the key, still owes the
forget. A unit of a direct parametrizer that restores a key the previous count placed in another
unit therefore reads its catalog at its start, without waiting for input. Before it tells a holder
that still names one of its keys to forget it, it makes sure of three things:

- **The key's branch goes on.** It can have ended while the unit's node was down, and then the holder
  drops its copy by itself. The unit goes by [the tables of the partitions](#branch-processor-state),
  as it does for every branch it restored. The table that names the branch can be the former
  partition's alone, as long as the next owner of the unit's own partition has yet to take the key
  over again.
- **A lifecycle it stored itself names the key.** The one it restored may be held in memory alone.
- **Its replicas have the key.** What they confirmed to the run before it does not count, so they
  [confirm once more](#what-a-replica-already-holds) what they already hold.

A key stays undecided, and its holder is told nothing, until a table names its branch or every table
that could has been confirmed. A unit that restores no such key reads nothing at its start. An older
lifecycle can name an [outdated copy](#claimed-keys-and-outdated-copies) of a key as well, which the
unit does not restore. The next input of an inherited key locates its copies, and the unit has the
older ones forgotten then, once its replicas have the key.

`shuttle_a_claimed_keys_input_and_forget_follow_a_stored_lifecycle_that_names_it` races two claims
with the saves they wait for over the production moves. Two scenarios kill every node before the
units' next periodic snapshots. In `A key that moved to a new partition keeps the window row it
saved there when every node is killed`, the claimant has just settled its claim. In `A key that
moves away and back keeps its newest window row when every node is killed in between`, the change is
over, and a later one gives the key back to its former holder. The external chaos scenario
[moved-branch](./cluster-chaos.md#moved-branch) repeats the first crash on the packaged image, while
another key still has to move.
`shuttle_a_saved_lifecycle_is_held_as_a_later_owner_history_begins` races the save's step into the
node's memory with the beginning of a later owner history, and so does
`shuttle_a_units_first_saved_lifecycle_is_held_as_a_later_owner_history_begins` on a node that held
no lifecycle before. Both cover the save beside the loop and the loop's own.
`shuttle_a_first_lifecycle_saved_as_a_later_owner_history_begins_is_held_and_offered_in_it` races
the whole save with the whole installation of a later history of the same owner, on a node that has no
route for the lifecycle yet.
`shuttle_a_lifecycle_stored_as_a_later_owner_history_begins_is_the_one_the_store_keeps` races either
save with that installation and with a replica's question, which has the lifecycle before it stored
in the later history.
`shuttle_a_lost_units_last_lifecycle_never_replaces_the_new_owners` races the last save of a unit its
node lost with the first lifecycle the node installs for the new owner. The scenario `A branch that
began while its former owner was away outlives the new owner` and the external chaos scenario
[replaced-owner](./cluster-chaos.md#replaced-owner) bring a former owner back as the replica of its
successor and then lose the successor.

#### Claimed Keys And Outdated Copies

A lifecycle can also name an outdated copy of a key. The unit had the key once, until an earlier
change of the count took it away, and the key's newest state lies in the unit that took it. The
lifecycle a unit stored before it [confirmed a forget](#confirming-a-forget) no longer names the key.
An outdated copy can therefore only come from an older one: the copy of a replica that was promoted
before it had fetched the newest, or the one a host kept that lost power.

So every stored lifecycle also says in which change of the partition count the unit stored it, or
that it stored it outside any. It names the change by the number of the partition epoch that the
change began, which no other change ever has. With that and the counts, a unit of a direct
parametrizer tells the two apart as it restores, whatever its node missed, and without asking
anybody:

- **While the count changes**, a unit stores a lifecycle that names a key the change brings it only
  once it has claimed the key. So a lifecycle stored in this change names such a key because the unit
  claimed it, and the unit goes on with it. In a lifecycle stored at any other time the key is an
  outdated copy. The unit leaves it out, and claims the key from its holder with the key's next
  input.
- **Outside a change**, no unit holds a key that its count places in another one, because a change
  ends only once that is so. A key that the lifecycle names, and that the count places elsewhere,
  goes on in that other unit or has ended there, whenever the lifecycle was stored. The unit leaves
  it out.

The next lifecycle the unit stores no longer names the keys it left out. A key that both counts place
in the unit never left it, and neither rule touches it. The external producer of an inherited
parametrizer places its keys, so a unit of one restores every key its lifecycle names, and the keys'
records settle where each belongs. Whatever stores a lifecycle on a unit's behalf keeps to the same
rule: a [forced recovery](./shutdown.md#when-the-former-owner-is-gone) that shortens one leaves the
change it names as it was, and the lifecycle of a [restored
backup](backup-and-restore-architecture.md) names none.

A parametrizer partition starts from the registry it stored by the same rule. It takes a key that it
left out over from the partition that has it, like every other key that one's catalog names. If it
went on with an outdated entry instead, it would have the key's present branch forgotten.

#### Copies A Key Left Behind

Not only a lifecycle can be outdated, but also a copy of a branch's state. When a key leaves a unit,
the last copy of its state stays in the store of the unit's node and of every replica, because the
numbers of a later branch of the key [go on from it](#checkpoint-replication). When the key comes
back, as after a count that grew and shrank again, a replica takes the lifecycle that names it
first, and the claimed state right after. If the unit's node is lost for good in between, the next
owner finds a lifecycle that names the key and, as the key's state, only what the key once left
there, however long ago. Without more to go by it would run the branch on from there and then have
the holder forget the good copy.

So a lifecycle stored while the count changes also says which copy of its state each branch was
claimed with: the identity of the state, which is what it depends on, such as a schema, a model or a
guest's generation, and the revision under which the claim stored the copy. Every copy the branch
has published in this unit since comes after that one. Every copy the key had left here comes before
it, because a claim [files what it receives](#checkpoint-replication) after the copy its node still
has. A [forced recovery](./shutdown.md#when-the-former-owner-is-gone) therefore counts a copy from
before the claimed one as none while another unit can still have the branch, and then leaves the key
out of the unit's list. Such a copy is not fetched, and two that differ are no conflict either. Once
no other unit can have the branch, the newest copy that is left is the best there is, and the
recovery takes that one. Only a recovery needs all this. A unit that restarts or moves finds its
lifecycle and the copies its branches stored on one node.

The branch keeps what its lifecycle says about it as part of its lifetime: through a restart and a
handover of the unit, a release that the claimant gave up, and a WASM reset that was aborted. It
ends when the branch's state begins anew here, as after a deduplicator's `SET DEDUPLICATE ON`, which
deletes the former state on every node. The copies of the new state count from zero again, in the
same history. So a unit that opens a branch's state compares what it opened with the claimed copy,
and drops what no longer holds. The replicas can still have the unit's former lifecycle at that
moment, and that one still names the claimed copy. So the unit offers them the renewed one at once.

### Confirming a forget

A holder that is asked to forget keys drops them in memory at once. A request that settles the
claim is confirmed only after its own node stores a state without them **and every replica assigned
by the committed schedule confirms that state**. An older record waiting at the holder may resume
after the local save, before the replica confirmation, while the removed key stays in the
transition's held count but is no longer a claimable copy. That local-only request does not bring
forward a processor or relay removal offer to the holder's replicas. The claimant starts a separate
settlement request after that local save, so the older record and other local forgets do not wait
for replica catch-up. The settlement request offers the saved removal promptly once the claimant's
replicas have the key; the regular snapshot can offer it earlier. Settlement waits for the holder's
assigned replicas to confirm the removal. Until the replica confirmation a crash or promotion can
bring the unit back with the keys as live branches or as rows, and the claimant asks
again to settle the claim. After confirmation the claimant never asks again. A copy that came back
then would keep the transition
open for as long as the key lives. The assigned replicas must therefore be current before the
holder reports the forget settled. The wait follows assignment changes: a newly assigned replica
confirms the state for itself, and a node that no longer owns the unit cannot settle its old wait.

Every forget waits for a stored state that leaves its keys out:

- **A processor** waits for the next lifecycle its unit stores, through the same save that
  [installed claims](#settling-an-installed-claim) wait for. The unit's loop starts it right after
  the forget. Forgets that arrive while a save runs share the next one. The unit's periodic
  snapshot offers an older input's local-only removal to its replicas; a settled removal is offered
  promptly when no other pending removal could discard a claimant's only recoverable copy.
- **A materialized relay** waits until the revision of its state without the rows is persisted, and
  asks the checkpoint writer to save it at once instead of at its next interval. The writer saves
  one checkpoint at a time, so all the forgets that arrive during a save share the next one,
  however many rows move. A settled removal is offered promptly when it is safe to offer the
  whole state; the periodic snapshot also offers local-only removals.
- **A parametrizer partition** stores its registry without the branch and offers that revision to
  its replicas. Its registry is the branch list from which a promoted partition restores.

The request waits on the task that serves it. The unit's loop or the relay's state task only drops
the keys and hands that task the wait, so a save holds back neither the unit's input nor its other
commands. A forget of a key the holder no longer has waits as well: a claimant repeats a forget
whose answer it never received, and the one before may have dropped the key in memory alone. A save
that fails confirms nothing and is not repeated. Its forgets wait for whatever stores the state
next, at the latest the unit's or the writer's next interval. When the unit's moves end first, the
request is refused as not ready and the claimant asks again.

A [quiesced backup](#a-quiesced-backup-keeps-the-forgets-back) that copies the holder's node keeps
back only what the unit asks of others. A forget it was asked for is confirmed during the copy too.

A removed key stays in the holder's published held count until its assigned replicas confirm a
stored state that leaves it out. It is absent from location and catalog answers, so an older record
cannot try to claim a copy already removed locally. The transition lasts for as long as a crash or
promotion could bring the key back. When a record shows during such a wait that another
inherited key goes on in the holder, that key leaves the published holdings at once. A unit that
still found it there would take over the branch that runs the record.

The published holdings say of each key whether the holder still answers for it. It does not answer
for a key it released, and a [state read](#processor-state-inspection-requests) that may include one
waits until the holder is told to forget it. A forgotten key is no longer in the state the holder
reads from, so a read goes on without it at once, however long the save takes.

A holder saves the revision without its forgotten keys at once. After a settled forget, a
processor or materialized relay offers that revision to its replicas promptly if every removal
in the offered state is safe; otherwise the later settlement of those keys or the regular
snapshot offers it. A parametrizer partition offers its stored registry. A replica
may keep older state bytes to support a later claim, but its current branch list or rows must not
restore a key the holder already gave away. A holder that also claims other keys in the same
revision still uses the usual claim rule: its own replicas must confirm the claimed copy before
the claimant asks that key's former holder to forget it.

- **A processor** keeps two lifecycles in memory while they differ: the newest one, which its node
  stores and which the unit goes on from when it starts again, and the one for its replicas. A save
  that only forgets wait for replaces the first alone while a key it leaves out was dropped for
  older input and its claim has yet to settle, because a claimant's replica may still lack that key.
  Everything else that saves or publishes a lifecycle replaces both: the unit's periodic snapshot, a
  paced offer of new branches, a [save on request](#saves-on-request), a reset, the unit's end, a
  save that an installed claim waits for, and any other save for a forget that settles a claim. A
  replica that asks gets the lifecycle for the replicas. While the store already keeps the newer
  one, the answer is read from memory.

  A forget that settles a claim waits for the replicas. So once its save has stored a lifecycle that
  they may have, it wakes the task that offers them [what changed among the unit's
  branches](#replica-catch-up). Nothing else would tell them in time. The end of the key's branch
  wakes that task too, but the task offers it with the lifecycle of that moment, and that can be the
  one from before the save. When an older record went on first, the branch even ended long before the
  claim settled. And a unit that restarted meanwhile can have no branch left. The forgets that settle
  within one publication interval share an offer, so each replica copies one lifecycle for all of
  them.

  The unit decides as the save starts whether its replicas may have the lifecycle, because that one
  leaves out every key dropped until then. While they may not, the removal waits for the next save
  that they may have, as it does when its own save failed. A key whose branch ended in the unit for
  good, and which no claimant asked it to forget, keeps no other removal back. A lifecycle that is
  too large for a save beside the loop waits for the periodic snapshot in its own time when only
  forgets wait for it.
- **A materialized relay's** checkpoint writer stores the records when it is asked to. For a forget
  that settles a claim it also offers the replicas what it stored, unless they would lose a row
  that a claimant's replica may still lack. For any other forget it offers them nothing. Its next
  regular save, the save for a sync, or its last one as the relay ends offers them the newest stored
  revision, also when nothing changed since that was stored. What the unit asks for puts no regular
  save off. A unit that took a row over asks for the offer as well while [the row's holder keeps
  input waiting](#records-of-one-key-in-two-partitions), and the same condition holds for that one.

A unit can be holder and claimant at once, as when a count grows from three to five. Its save for
its forgets can then store a row it has just claimed, and offers it to nobody. The unit does not
wait for its replicas yet then. As for every materialized claimant, that wait begins once they were
offered a revision with the row.

After a crash the store alone is left, and it does not say whether the replicas were told of the
lifecycle it keeps. A unit of a parametrizer with several partitions, or in a transition, may have
given keys away, so it publishes the lifecycle it restored once more with its first periodic
snapshot, although nothing changed since. Every other processor's unit publishes it [as it
starts](#naming-a-new-branch-to-its-replicas). A relay's replicas are offered its restored records
with the writer's first regular save, because a crash begins a later history of the owner. If a unit
claims a row again that its restored records already hold, they are offered those records at once.
They have to confirm them before the row's holder is asked to forget it, and the state's next
regular save can be long in coming. A fresh forget waits for the assigned replicas in this
owner history to confirm the copy; the store alone does not say which replicas have heard it.

A [planned move](#ownership-handoff-drain-before-freeze) of the holder's unit is no crash, but it
raises the same question. The move freezes the unit and captures its stored state, and the next
owner starts from exactly that. A frozen unit [refuses a
forget](#a-planned-move-of-a-holder-keeps-its-released-keys) for this reason, and a forget that began
before the freeze has to be over by the capture. Otherwise its key would come back at the next owner,
although its forget was confirmed, and the save for it could replace the captured revision before the
next owner has fetched it, which would fail the move. So the unit counts a forget as its own work
until its keys are dropped, and the move captures the unit only after that. For a processor the
count ends once the branch's stop runs, because the capture waits for every step of the unit that
still runs.

A forgotten key thus stays gone after the holder's server restarts on the same node or one of its
confirmed replicas takes over the unit. A processor's local save is buffered, as every save of a
lifecycle is, so a host power loss can still lose that local write; the claimant then follows the
ordinary recovery and claim path. The relay's checkpoint is synchronized before it counts as
persisted. No forget is reported as settled while an assigned replica still has a branch list or
rows that would restore the moved key.

A parametrizer's own partition can come back with a forgotten key in the same two ways. Its claimant
[asks it once more](#partition-transitions-and-key-claims).

`shuttle_a_forget_is_confirmed_only_once_the_stored_lifecycle_no_longer_names_its_key` and
`shuttle_a_materialized_holder_confirms_a_forget_only_once_the_stored_rows_lack_its_row` race
repeated requests with the saves they wait for and with the holder's own interval.
`shuttle_a_list_stored_beside_the_end_of_its_branch_is_offered_with_it` races the lifecycle a save
stored, and its wake-up, with the end of the key's branch over the loop that makes the offers. The
owner tests of the save check that it wakes that loop, and only once the store keeps the lifecycle.
In the scenario `A count change ends long before the next regular save when the end of a moved key's
branch is offered at once`, a unit saves on its own once an hour, and 10 ms lie between two offers.
`shuttle_a_planned_move_captures_no_row_whose_forget_its_materialized_holder_confirms` races a
forget of several rows with the drain, the freeze and the capture of a planned move. A move of the
claimant raises the question from the other side, and [A planned move of a claimant takes no key
in](#a-planned-move-of-a-claimant-takes-no-key-in) answers it. In the scenario
`A partition returns without the keys it gave away when only its server is killed`, the claimants
run on, so nobody asks a second time, and another key still has to move. The external chaos scenario
[moved-branch](./cluster-chaos.md#moved-branch) does the same on the packaged image with `--fault
holder-crash`. The waits are asynchronous, so Deloxide does not observe them.

### A Planned Move Of A Holder Keeps Its Released Keys

A planned move can begin while a claim of one of the unit's keys is still settling. The move
captures the unit once it is frozen, released keys included. If the holder forgot a key after that,
its next owner would bring the released copy back, and the claimant, told that it is gone, would
never ask for it again. A frozen holder therefore refuses to forget as not ready, and the claimant's
step waits for what the unit publishes next. The unit's next owner publishes what the unit holds as
it starts there. After a cancelled move the unit goes on where it was and holds what it held, so it
publishes that once more when its freeze ends, provided it refused a forget meanwhile. A frozen
holder still releases keys, because the input that waits for such a key can be what another unit's
move waits for.

Because a frozen holder may release a key after the move captured its state, two further rules keep
a due result from leaving twice when the key's timer expires before the claimant's forget reaches the
old partition's next owner:

1. **Frozen release runs under `UnitCourse::HandedOver`.** When a frozen holding unit answers a
   release, the branch stops under `UnitCourse::HandedOver` rather than `UnitCourse::RunsOn`. A
   window or WASM guest whose timer fell due during the freeze therefore emits nothing on the frozen
   holder and leaves its captured checkpoint revision untouched (so an unfetched move capture is
   never overwritten). If the move is called off, the released branch is already stopped and stays
   quiet on thaw, while unclaimed branches thaw normally and send what fell due. A reorderer still
   flushes any due `MAX TIME` rows under `UnitCourse::HandedOver` because a move carries no held
   reorderer rows.
2. **Restored misplaced branches rest on the next owner until confirmed absent.** When a holding
   unit starts inside an open partition transition, every restored misplaced branch whose processor
   starts results in time (`WindowProcessor`, `WasmProcessor`, `Reorderer`, `Correlator`) begins
   resting (`BranchRestState::Pending`), suppressing its timers and treating stops as
   `UnitCourse::HandedOver` / `Forget`. Once its partition lists decide, `RestedTakeoverChecks`
   groups those resting branches by their claimant unit (at most one in-flight check per claimant
   unit, never per key) and asks the claimant `PartitionTransitionRequest::ClaimStatus` on the
   claimant's reads channel, which answers immediately without waiting on lifecycle steps,
   checkpoints, resets, or input:
   - **`Taken`:** the claimant holds the branch. The resting branch transitions to `Taken` and stays
     quiet until the claimant's `Forget` drops it, however late that `Forget` arrives.
   - **`Claiming`:** the claimant is still claiming or building the key. When every asked key is
     `Claiming`, `until_partition_step` waits on the claimant's next holdings publication (or the
     next installed revision) and asks again — no timer is added.
   - **`Absent`:** the claimant neither holds nor is claiming the key. After confirming the branch
     is still named by its partition table (`UnitBranchLists::find == ListedLifetime::Named`), the
     holding unit wakes the branch immediately so an unclaimed moving key sends its due result once
     without waiting for another record.

**Materialized relays.** Giving a materialized relay's row away after handoff capture does no harm.
A materialized relay is passive state with no timers; `CaptureRelease` and `ConfirmRelease` never
write a new checkpoint so they cannot overwrite an unfetched handoff capture; `SHOW` ranks `Claimed`
copies strictly above `AwaitingClaim`; `DELETE` and `UPDATE` skip misplaced keys on direct
partitions; and the claimant's retried `Forget` drops the duplicate copy once the next owner starts.

The owner test `a_frozen_holder_gives_a_key_away_and_forgets_it_only_once_its_freeze_ends` holds a
processor's unit to the frozen-forget rule, and one that names a row in place of a key does the same
for a relay's. `a_step_whose_holder_moved_waits_for_what_the_holders_next_owner_publishes` holds the
claimant's wait to the holder's next owner. In `src/runtime/processor_claim_move_tests.rs`,
`a_frozen_holders_release_suppresses_a_due_timer_and_preserves_its_captured_checkpoint`,
`a_called_off_move_keeps_a_released_key_quiet_and_lets_unclaimed_keys_send`,
`a_release_after_a_called_off_move_sends_the_due_result_once`,
`a_restored_misplaced_branch_rests_until_claimant_answers_and_stays_quiet_when_taken`, and
`a_restored_misplaced_branch_wakes_on_holdings_change_when_an_in_flight_claim_settles_absent` cover
frozen releases, called-off moves, and resting misplaced branches, and
`shuttle_a_claim_racing_a_planned_move_sends_the_due_result_once` races a claim against drain,
freeze, capture, departure, and next-owner start over the production unit loop.
`tests/features/cluster/key_claim_during_move.feature` verifies window, WASM guest timeout, and
reorderer `MAX TIME` moves on three nodes, and the external chaos scenario
[claimed-timers](./cluster-chaos.md#claimed-timers) qualifies it on the packaged image.

### A Planned Move Of A Claimant Takes No Key In

A planned move can also begin while the unit still claims keys. The move captures the unit once it is
frozen, and the next owner starts from what was captured. A key that the former owner took in after
that would stay behind with it. Its node would save the key, and the holder would be told to forget
its copy, so no running unit would have the key any more. If that save came before the next owner had
fetched the captured state, it would even replace that state, and the move would fail. A key therefore
either is in what the move captures, or stays with its holder until the move is over. Which one it is
depends on what waits for the claim:

- **Input waits for the key.** The parked input counts as the unit's work. The drain waits until the
  key is settled and its input has run, so the move captures the unit with the key. This holds for
  every claim that a record begins, in a processor's unit as in a relay's.
- **The key's holder waits for an answer.** A processor's unit also claims a key that its holder
  [offers](#keys-whose-records-never-arrive) it. Such a claim counts as the unit's work from its
  beginning to its end, so the drain waits for it as well. A unit that a move holds takes no offer.
  The holder keeps the key and offers it again after a later scan, to whichever owner the unit has
  by then.
- **Nothing in the unit waits for the key.** A relay's unit claims every row its catalog names as it
  starts, and a [statement that changes state](#state-changes) can have either kind of unit claim a
  key. So can the key's holder, while [records of the key wait
  there](#records-of-one-key-in-two-partitions). Such a claim does not count as the unit's work, so
  the move does not wait for it, and the unit can be frozen before the key arrives. A frozen unit
  takes no claimed key in. The claim's report waits for the end of the freeze, and the holder keeps
  the key meanwhile, because a release changes nothing there.

A key can also arrive in the very moment the unit is frozen. A relay's state task runs beside the
capture, so it counts the row it takes in as the unit's work before it looks at the freeze, and the
drain reads that count once more after it published the freeze. Either the drain finds that work and
lifts the freeze again until it is done, or the task finds the unit frozen and leaves the row with
its holder. A processor's unit takes claimed keys in and answers the capture in one loop. A turn of
that loop that did not see the freeze yet ends before the capture begins, so the capture has its key.

When the move is called off, the unit takes the key in as soon as the freeze ends. When the move
completes, the report ends with the former owner's task, and the next owner claims the key from its
holder again: a relay's unit from the catalog it reads at its start, a processor's unit with the
key's next input, offer or statement. A holder where records of the key wait asks the next owner as
soon as the schedule names it. Nothing is refused for good, and no record waits longer than the
move. A claim whose report waits still counts among those the unit may have [in
flight](#partition-transitions-and-key-claims), so a frozen unit keeps no more rows waiting than
that.

The owner test `a_frozen_materialized_unit_takes_in_a_claimed_row_only_once_its_freeze_ends` holds a
relay's unit to this rule. A processor's unit is held to its three cases by
`a_planned_move_waits_until_the_key_a_record_asked_for_has_settled`,
`a_planned_move_waits_until_an_offered_claim_has_ended` with
`a_unit_frozen_by_a_planned_move_takes_no_offered_key`, and
`a_frozen_unit_takes_in_a_key_a_statement_asked_for_only_once_its_freeze_ends`.
`shuttle_a_planned_move_captures_every_row_whose_forget_its_materialized_claimant_asks_for` races the
claims of two rows with the drain, the freeze and the capture of a planned move, which is then
completed or given up. `tests/features/cluster/relay_partition_move.feature` holds a row back until
its claimant was captured, for a move that completes and for one that is given up. The external
chaos scenario [moved-rows](./cluster-chaos.md#moved-rows) drains the claimant's node while thousands
of rows move on the packaged image. The waits are asynchronous, so Deloxide does not observe them.

### State changes

`DELETE ... STATE` and `UPDATE ... STATE` change rows that live tasks own ([Changing
State](./state-inspection.md#changing-state)). It reaches them through the commands those tasks
already take, and it holds nothing while it waits. The task of the statement's run on the owner works
in pages of at most 1,024 branches, which it takes from the published branch table of the unit's
partition in key order, narrowed to the key range the statement's condition selects and starting
behind the key position the previous page reached.

**Confirming the tables.** A node cannot tell that it missed a branch. A page that went by an
outdated table would pass over that branch, and the statement would report that it is done. So a run
first waits until the unit has restored its branches, and then has the partition's owner confirm the
table (`StateChangeUnit::confirm_branch_tables`), by the [question a unit asks after a
restore](#branch-processor-state). A node that has no table yet gets it with the answer. While the
partition count changes, the run has the tables of all partitions of the change confirmed, in the two
rounds that [locate every branch](#branch-processor-state) (`Runtime::locate_branches`).

- **Nobody else waits for the answer.** The run asks before it takes the unit's turn, and the question
  leaves the table in use for everybody else. Runs that ask at the same time share the next question.
  The wait ends with the answer, with the statement or with the unit's task, and has no limit of its
  own.
- **The statement asks once for each unit.** The answer counts for as long as the unit's task runs.
  Every task has a name of its own. The run hands that name back with its end, together with what was
  confirmed, and the statement's next run in the unit begins with it. A page goes by the tables only
  if the task it meets has that name.
- **What the node learns later counts too.** Each page looks first whether the tables are still as new
  as they have to be. They are not, once a unit of the node has a branch that they may lack, because
  it restored the branch, kept a row of it or [takes it
  over](#partition-transitions-and-key-claims), or when an inherited partition transition replaces a
  prior owner mid-statement (`TableConfirmation::given_branches_pending`, consulted only by
  `view_to_change()`, never by `settled_view()` so `SHOW ... STATE` never waits for it). The page
  then visits no branch, and the run asks again.
- **Orphaned given-away branches under `PARTITIONS INHERITED`.** When a new inherited partition loses
  the node keeping its branch table before any replica had a branch that just moved, the former
  partition's table still names that branch as given away (`BranchTableStanding::Released`) while the
  replacement owner's table lacks it. After `locate_branches` confirms the transition tables,
  `Runtime::confirm_given_branches` checks `BranchTableView::has_released()` in O(1) — sending no
  extra requests when none exist. When an orphaned release exists (present as `Released` in some
  confirmed peer table and absent from every other confirmed partition's active list), the statement
  reads those peers' claim catalogs for keys given to this partition (`read_catalog_of`), asks this
  partition's owner to take over any missing keys (`request_key_takeover` -> `answer_key_takeover`),
  waits event-driven on branch-table updates, member returns, and service creations (cancellable by
  `CANCEL AFTER`, cancellation, or unit end, with no new timeout, and holding up only this statement),
  and confirms this partition's table once more before running pages. To prevent lost takeover
  wakeups when `answer_key_takeover` races `reconcile_inherited_claim_catalogs` or a planned-move
  capture hold, `InheritedCatalogDemand` tracks monotonic requested and completed pass numbers:
  `answer_key_takeover` records a requested pass even while `claims` is held or captured (and notifies
  `service.takeovers` whenever not held for capture), and `reconcile_inherited_claim_catalogs`
  completes only the pass number captured before reading catalogs.

One page at a time works on a unit: each page waits for the unit's turn, an asynchronous lock that is
first come, first served and that no data path takes. The unit's task holds a guard beside that lock
while it runs. Its drop, however the task ends, ends whatever the page waits for.

For a deduplicator, a page goes through these steps:

1. **Find.** The page sends the branches to the unit's supervisor as one read. The supervisor
   answers with the unit's own running part of each branch. It keeps the read while a branch is not
   settled, because it is restored, opened, stopped, claimed or released right now, or because the
   unit has no part of it yet while a step creates the parts of new branches. It looks again after
   each of its events, since every one of those changes begins and ends in one.
2. **Publish.** The page asks each branch to publish its keys as they are. The branch drops expired
   keys first and publishes only when something changed since its last publication.
3. **Judge.** The page evaluates the condition over those generations on its own task, behind the
   data-path semaphore, and waits for a permit and for memory there. The branches go on with their
   messages. Rows of several branches share an evaluation of at most 1,024 rows.
4. **Remove.** The page hands each branch the keys to forget. The branch removes the ones it still
   has, publishes what is left and answers with their number.

Steps 2 and 4 are events of the branch: it applies them between two batches, after a checkpoint or a
stop that arrived before, and answers its other commands beside them. Without a condition a page
skips the steps 2 and 3, and a condition that reads only the branch key is judged once per branch.

A materialized relay's rows are published already, so a page judges them first and then asks the
unit's state task to change the selected records between two batches. The task compares each record
with the one that was judged, and a newer record that replaced it in the meantime stays.

- A `DELETE` removes the selected records in one command. Any record the task still has for a branch
  goes with the judged one, unless it is newer.
- An `UPDATE` first computes the corrected records on the page's own task, behind the data-path
  semaphore, and waits for a permit and for memory there. It takes them chunk by chunk: at most 1,024
  records whose fields the `SET` list reads amount to one cooperative unit of bytes, or one record
  that is larger alone. The task puts the corrected records of a chunk in place in one command before
  the page computes the next chunk. Each keeps the timestamp and the watermarks of the record it was
  computed from, so whether an arriving record is newer is decided as it was before. The command
  advances the relay's revision once and does not suspend, so the task cannot end between two records
  of a chunk. A page that goes on with the unit's next task therefore computes nothing from a value it
  stored itself.

**Withdrawing a change.** Each removal is a ticket with two sides. The owner of the state claims it
before it touches a row, and the statement can withdraw it until then, so exactly one of them
decides. A cancelled statement withdraws what no branch began and waits for what a branch began. A
branch that ends before it claims a ticket drops it, which tells the statement that nothing changed.
The page then looks for the branch once more, only to learn how it ended. A branch its partition
removed is gone with its state, and one that runs in its place by now is a later lifetime of the key,
which began without it. A branch whose task ended by itself is in the same lifetime still, whether
the ended task's slot is in place, the branch's next task runs, or neither. That one goes on with the
keys the ended task published, so the page names it as interrupted. It names a branch it finds without
a task from the start the same way. A page changes no branch a second time. What a branch that runs
anew remembers is newer than the statement's turn there.

**Moves, alterations and stops.** The steps 2 and 4 count as the unit's own work, so whatever drains
the unit, a planned move, an alteration or a stop, waits for the step a page is at. It never waits
for a further one: while a drain is registered with the unit's work count a page begins no step, and
the end of the last registration wakes it. Otherwise a statement with many branches could keep that
count above zero for as long as it runs. A step that passed the check just before a drain registered
is the last one.

A commit and a planned move drain the unit once and replace its task afterwards. A step that began in
between would end half done with that task, and the statement would have to name branches that nothing
is wrong with. Both hold the unit on its node until they are done, so a page begins no step while such
a hold stands, and the end of the hold wakes it. A page reads the holds again once it counted its
step. A hold is registered before its drain reads the count, so either the page sees the hold and
takes the step back, or the drain sees the step. A unit frozen for a planned move begins no step
either, so nothing is published after the state was captured for the next owner.

Finding and judging hold no such count, so nothing waits for a condition. A page whose unit ends
reports how far it came, and the unit's next task goes on behind that branch.

A page finds a unit's branches in the tables of its parametrizer's partitions, and a node keeps those
in place through every schedule change. A change that fails puts back only the partitions it had
replaced, each in one step, so no page and no reader meets a moment without a table. What the owner
said while another service was in a partition's place can be missing from the table that comes back,
so a statement has it confirmed anew before its next page.

A page begins no step while its domain is paused or stopping, or while its node saves its state,
although the unit still runs then. Whoever brought the domain to rest counts on what it read of its
work, so the page waits for the next revision this node applies, looks at the domain again, and goes
on once it runs. It looks once more after it counted its step as the unit's work. If the domain came
to rest in between, the page takes the step back and waits. If not, the step was counted first, and
the drain sees it.

**Partition transitions.** Where the count places the keys, a page walks the tables of all partitions
of the change, and the branches that these [note as gone from their
partition](#partition-transitions-and-key-claims) as well. So it also comes to a branch that moved
after the owners' second answers, although no table of the node may name it. Where a transport places
them, a unit's own table alone tells which branches a record gave it, and the page walks that one. It
[misses a branch](./state-inspection.md#while-the-partition-count-changes) there that the table's
owner lost and has yet to take over again.

A key's state is then found under one of five conditions, which the unit's task decides for each key
from its own records and from what the units that held the key before told the statement:

- The unit still has the state, and no unit settled the branch: the page changes it.
- The unit gave the state away, or took it over from a unit that had settled the branch: the page
  leaves it alone. The claim's origin and the start under which the holder settled the branch tell
  the two apart. A holder that settled it at that start or an earlier one did so before it released
  the state.
- The state is the unit's own, which only a key that inherits its partition can have in two units at
  once: a record of the key reached the unit's present task while no other unit had a state to give
  away. The page changes it unless a page of this very unit did, whatever another unit did with the
  state it has.
- The holder said that the state had left it, and it has not arrived: the unit asks for the key as
  the key's next row would, although no input waits for it, and the page waits for the claim to
  settle.
- The key moves right now: the page waits, woken by the task's own events. A branch that a
  processor claimed moves until a stored lifecycle of its unit names it.

A key can be claimed for a statement while no input of it waits, so nothing counts the claim as the
unit's work, and a planned move can freeze the unit before the state arrives. [A frozen unit takes no
claimed key in](#a-planned-move-of-a-claimant-takes-no-key-in), so the page waits for the end of the
move.

A node that stops can [give a claim up](#records-of-one-key-in-two-partitions), because a node the
claim needs is gone for good. The key's state then still lies with its holder, so the unit drops the
page's question without an answer instead of calling the state gone. The page waits for the unit's
end, and the statement goes on with the unit's next task.

The decision is a synchronous function of `nervix-branches` with [proofs of its
own](./kani-proofs.md#the-registered-families). A relay changes a claimed record only once the
holder has forgotten its copy, because a read that finds no record in the current unit continues
with that copy. So the page also waits for the replicas of the relay's unit, which have to have the
record before the holder is asked. The same goes for a record that other units still have [older
copies](#several-copies-of-an-inherited-key) of.

A unit no statement runs against pays one check of an empty slot in each turn of its loop. The branch
keeps the change beside its other commands and pays nothing for it while there is none.
`just bench-state-units` measures the path of a batch through each of the two units while no
statement runs.

## Ordering Fences

Four fences remain because they define externally observable order or ownership. Each is scoped to
the smallest identity that carries the guarantee. They do not provide general-purpose mutual
exclusion for unrelated batches.

### Per-slot delivery gate

A remote delivery slot is scoped to one destination, relay, payload role, and branch. Its
asynchronous gate permits one delivery at a time for that logical channel, from its first ask to its
end. The gate preserves FIFO order from serialization through admission and ensures the channel
sequence is allocated in the same order. Other destinations, relays, roles, and branches use
different slots and continue independently.

The branch's part of the relay keeps its slots, and whoever sends has the part in hand, so no
delivery looks a slot up. The slot to the relay's owner is shared by every sender of the branch on
this node, which take their turns on it in the order they came. The slot to another node that reads
the relay belongs to that node's queue in the part, and the one run that empties the queue is its
only sender. A slot is made for one route, under the part's lock, so no channel ever has two
sequence owners, and it ends with that route. The small sequence state is updated only while the
slot gate is held, and its synchronous guard never crosses an await.

### Dispatch-gate engagement

The relay dispatch gate separates ordinary publication from a model change, ownership handoff, or
shutdown operation that must know every earlier dispatch has left. On the open path, a publisher
raises an atomic in-flight count with a read-modify-write and then checks an atomic closed flag. An
engagement closes the gate and then reads the count with a read-modify-write as well.
Read-modify-writes of one count are totally ordered, so either the publisher's comes first and the
engagement counts it, or the engagement's comes first and the publisher's acquires it, observes the
gate closed, rolls its count back, and waits. A plain load of the count would not do: it may return
a count from before an increment that preceded it, while that publisher's own load of the flag still
finds the gate open. Leaving releases what a dispatch did under its permit to the engagement's next
read, and the last dispatch to leave a closed gate wakes the engagements waiting for it.

The engagement state is consulted only while the gate is closed. Once all earlier permits leave,
the engagement owns a lease and the protected mutation can proceed. The acquisition deadline bounds
waiting for that fence; a successfully acquired lease remains engaged until its owner releases or
drops it.

Each relay on a node has two such gates, and so has each unit of a divided relay. One stands before
the batches that enter the relay here. The other stands before the batches that entered it at its
owner on another node and are for readers here. A sender takes a permit of its unit's gate and of
the whole relay's gate together and holds neither while it waits, so a fence on one gate never waits
for a sender that waits at the other. A hold states which gates it closes (`RelayHold`):

- A coordinated hold (an alteration, a partition change or an ownership handoff) waits for the
  relays to empty before any node changes a route. It closes only the gates before entering batches
  (and reads of materialized relay state when held), and the relays empty by delivering what they
  took, to readers here and on other nodes.
- A local schedule swap replaces the readers of a relay, so it closes both; while materialized relay
  state changes hands it can hold state reads separately (`engage_state_reads`).

A sender waits for its place before it comes to the gates ([Relay branch
parts](#relay-branch-parts)). Once it has passed them it stores its batch in one step without a
wait, and its permits end with that step. A closed gate keeps the sender waiting with its place in
hand and without a permit. So a hold costs no sender its turn, and a fence waits only for the
batches being stored at that moment, however many senders wait. Under the permits a sender reads the
owner's route and the lists of readers, and no change replaces them before the batch is stored.

A batch on its way to another node keeps no permit either. A closed gate starts no delivery to the
relay's owner on another node. A delivery already under way waits at the owner's gates undecided,
and the owner admits it exactly when it has stored the batch, which counts as the relay's work there
from then on. A batch the owner sends to readers on another node has left its place, and the owner
counts it as on its way until the other node has stored or refused it, so no drain reads the relay
empty while a batch is between two nodes. While a swap on that other node has the gates closed, the
delivery waits there. No fence therefore waits for another node, two nodes that swap at once never
wait for each other, and no hold refuses a batch.

Forced ownership recovery and a completed planned handoff change where a unit's batches go in the
same way. The route to the unit's owner is one value with one cancellation, and so is each route to
another node that reads the unit. The swap holds the gates, installs the next route and ends the one
before. Whoever waits for a place here, or has a delivery on its way along the ended route, then
follows the one that replaced it, and a change of one partition leaves the routes and channels of
the others alone. After a planned handoff the former owner still answers what was under way. After a
forced recovery it may never answer, so a delivery settles without its answer once this node cannot
reach it. The routes of an owner that leaves this node stay open until its parts have handed on what
they hold, and there it takes failed probes for the whole `NODE_UNAVAILABILITY_TIMEOUT`.

A delivery to the former owner that was never admitted there holds nothing on that owner, and its
producer, which holds the rows with their acknowledgements untouched, sends them along the published
route, into its own part of the relay when the unit moved to its node. A producer whose own branch
ended meanwhile fails the rows instead. When the owner left the cluster and no route has replaced it
yet, the delivery waits for that route, or for the owner's return, within its admission bound, and
fails at once when its own node stops. Each further delivery follows another route change, so a
producer never loops on an ended route. Remote admission that may have reached the former owner
reconciles by cancellation. The receiver's answer or the end of its run can resolve the attempt. An
answer that the delivery was cancelled before its admission leaves its rows with no owner, so the
producer carries them on to the published route in the same way, which is how a live owner that runs
no graph gives back what it holds. The receiver starts the watches of a batch's records only once it
has admitted the batch, so a cancelled delivery leaves nothing behind that could fail them. After a
forced swap withdraws the exact route, failed local health probes also let the delivery end while
cancellation continues. Unconfirmed deliveries fail their record ACKs for ingestor retry. Work
confirmed as admitted keeps its acknowledgement obligation. The owner tests
`a_batch_forwarded_to_a_departed_owner_follows_the_route_that_replaces_it`,
`a_batch_waiting_to_store_its_records_follows_the_route_that_replaces_its_departed_owner`,
`a_batch_held_before_its_grant_follows_the_route_that_replaces_its_departed_owner`,
`a_produced_batch_forwarded_to_a_departed_owner_follows_the_route_that_replaces_it`,
`a_producer_that_ends_during_the_failover_fails_its_forwarded_rows`,
`a_delivery_whose_owner_left_waits_for_the_route_that_replaces_it_holding_no_gate`,
`a_delivery_whose_owner_left_goes_to_that_owner_when_it_returns` and
`a_stopping_node_fails_a_delivery_whose_owner_left_at_once` drive this through a loopback cluster
whose former owner nothing routes to, and the three-node `failover_forwarding` Cucumber scenario
forwards an acknowledged post to a stopped owner while the forwarding node's failover installation
is held. `a_batch_a_live_owner_never_admitted_follows_the_route_that_replaces_it`,
`a_batch_a_live_owner_admitted_does_not_follow_the_route_that_replaces_it`,
`a_producer_that_ends_fails_the_rows_a_live_owner_never_admitted` and
`an_owner_watches_no_record_of_a_batch_it_never_admitted` drive it over authenticated transports to
a former owner that is live, and the three-node `unloadable_graph` Cucumber scenario posts an
unacknowledged record to a relay whose owner runs no graph while that relay's work moves.

The new owner learns of the change on its own, and the routes of the forwarding node say nothing
about how far the new owner has come. The route to a unit's owner therefore carries the newest
committed revision known to install it, a delivery names that revision, and the receiver compares it
with its own route and with the newest revision it has applied, as [Cancellation And Branch
Changes](interconnect.md#cancellation-and-branch-changes) describes. The receiver reads its applied
revision before the route it judges with it, and a node installs a revision's routes before it
counts the revision as applied. A delivery that arrives as this node becomes the owner is therefore
never judged by a route older than the revision it was compared with. A held delivery waits for
events alone: the end or the replacement of the route it was judged by, the return of an owner that
left, and the next revision this node applies.

A batch that was given back stays with its sender, which waits in `Runtime::later_owner_route` until
its own route stands under a later revision. A replaced route ends that wait, and so does a newly
applied revision that kept the route: whoever sees such a revision first records it on the route. A
route's value never changes. Recording a later revision puts a new value in its place that shares
the end of the one before, so the channels and the deliveries along the route go on, while everybody
who compared the former value looks again. Meanwhile the batch keeps its turn on its branch's
channel and holds no dispatch permit.

The next route comes with this node's next installation, and an installation ends the parts it
replaces before it installs any route. A part ends once the work it has in hand went on. That work
can be the very batch that waits for the route, or it can stand behind such a batch, and then the
part and the route would wait for each other. An installation that waits for the end of a part with
work in hand therefore says so for the part's domain as long as it waits
(`Runtime::wait_for_unit_end`). A batch of that domain that was given back awaits no route
meanwhile: its rows fail with `RemoteDispatchError::NoRouteBeforeWorkEnds`, whichever of the two
waits began first. A unit has work in hand while a relay keeps a batch it has not read, while it
counts admitted work, and while its emitter holds a message. A message parked on `REQUIRED WAIT` is
handed over and does not count. An ingestor's intake goes on until its source ended, and no count
shows the rows a WASM guest keeps for its next flush, so the end of either counts as a wait for work
unless a coordinator's hold covers the unit. The end of a reorderer that releases its held rows
counts as well, and so does the end of a whole domain's execution, after which no route of the
domain comes here any more. Such waits arise on a node that catches up on a revision it missed, and
for an entity a statement drops while it works. A coordinated change commits once the parts it ends
hold nothing, so its installations say nothing, and the batches that wait for their routes get them.

`a_remote_ingress_waits_for_its_failover_owner_to_install`,
`a_remote_ingress_waits_for_the_change_its_route_came_from` and
`a_remote_ingress_waits_for_the_first_route_of_an_execution` cover a receiver that is behind,
`a_remote_ingress_that_followed_a_replaced_route_is_given_back_at_once` one that is ahead,
`a_remote_ingress_that_followed_a_change_since_undone_is_given_back` one that reached two revisions
in one step, and `a_held_ingress_is_given_back_once_its_change_was_passed_over` one whose graph the
revision leaves as it is.
`a_remote_ingress_for_a_partition_unknown_here_waits_only_for_the_change_it_came_from` sends to a
partition the receiver's graph does not have yet. On the sender's side,
`a_batch_its_owner_gave_back_waits_for_the_next_route_holding_no_gate`,
`a_batch_given_back_goes_to_its_owner_again_under_a_later_revision`,
`a_batch_given_back_fails_while_an_installation_waits_for_work_in_hand` and
`a_stopping_node_fails_a_batch_its_owner_gives_back_at_once` cover what becomes of the batch.
`a_batch_given_back_does_not_hold_up_an_installation_that`,
`a_batch_given_back_does_not_hold_up_the_replacement_of_the_generator_that_made_it` and
`a_batch_given_back_outlasts_an_installation_that_ends_an_idle_part` install a graph on a node whose
batch another node gave back.

The relay holds the two halves of a cut batch as two batches: each half's message range is published
before the whole batch's range ends, and each counts by the bytes of its own rows. A DROP therefore
finds every message the relay still holds, and counts each once, whenever it reads them. The
production-owner Shuttle check `shuttle_a_drop_racing_a_cut_batch_counts_each_message_once` races a
DROP with a cut and the end of the first half.

The Shuttle checks run the production relay. In
`shuttle_a_swap_fence_never_waits_for_a_producer_that_waits_for_its_turn` a swap gets its gates
while three producers wait for one place and nobody reads. In
`shuttle_senders_keep_their_turns_through_a_hold_and_past_one_that_gives_up` the batches enter in
the order their senders came, whenever the hold closes and whenever a sender gives up.
`shuttle_a_batch_is_inside_before_its_relay_changes_the_owner_or_never_enters_here` races a change
of the owner with a batch that waits for its place or for the gates, and
`shuttle_routed_batches_pass_a_hold_that_empties_the_relay_and_wait_for_a_swap` holds both kinds of
hold to what they close. `shuttle_an_owners_move_ends_the_ways_of_its_own_partition_alone` moves one
partition's owner, by force and as planned, while a sender binds: the sender's channel leads to the
next owner or has ended, and the sibling partition's channel stays.
`shuttle_a_withdrawn_way_is_settled_after_its_last_delivery` lets whoever withdraws the route to a
node wait for each delivery that began along it, and none begins afterwards. The three-node
`forced_failover_delivery` Cucumber scenario holds the former owner's admission and runtime
preparation, checks delivery and a later revision before releasing it, and runs in the active, order
and lifecycle-stress Deloxide selections. Those selections observe the tracked gate,
channel-ordering and ACK-owner locks; asynchronous cancellation, admission waits and network
behavior retain the complementary Shuttle, public-scenario and external Chaos evidence.

A coordinated hold, and a WASM state reset's gate, engage their cluster nodes one after another,
each once the one before has confirmed its part, and a cluster node confirms once no batch keeps a
permit of the gates it closed. No confirmation waits for another cluster node's gate, so owners that
hand batches to each other engage in any order
(`shuttle_a_hold_engages_while_a_writer_on_another_cluster_node_sends_into_a_relay_it_closes`).

The cluster nodes that own none of the closed relays go first, and both groups go in name order. The
reason is what a node ends before it closes its gates. A node that still answers a hostname for its
previous owner runs an ingestor that the schedule dropped ([Hostnames That Pass Between
Domains](./execution-plans.md#hostnames-that-pass-between-domains)). Such an ingestor runs on
through an ownership handoff. For an alteration or a partition change, a node ends it before closing
any gate of its own (`Runtime::end_released_ingestors`) and waits until its last batches are in the
relays it writes into. Only owners take batches in, so those relays are still open while the other
nodes end such ingestors. A node that owns one of the closed relays itself can still find the relay
of an earlier owner closed. The hold then ends at its deadline, and the ingestor has ended by the
next attempt.

A local schedule swap engages its holds upstream first, because every part it stops delivers what it
holds before it ends, with no limit of its own. Before any engagement it stops the generator units
it replaces and the ingestor units whose rows reach a relay it holds. Then it stops every reader it
replaces, a processor, a reingestor or an emitter, in the order rows flow, each once a hold on that
reader's input relays is fenced. Its main engagement covers every relay it holds. Each engagement
stays engaged until the swap publishes or puts the previous execution back; two engagements of one
gate coexist and release on their own. A stopping part therefore delivers only into relays no
engagement of its own swap holds yet, and since a domain's graph has no loops, no stop waits for a
hold its own swap engaged ([Execution Plans](./execution-plans.md)). The swap also holds every
registration it replaces, so a batch the relay accepted before the hold waits in the relay for the
reader that follows, and for the previous one when the swap fails.

The three-node attached-emitter move scenario injects a stale drain report without any batch while a
batch stands with its place at the owner's gates. That puts the batch beside the local swap even
when the coordinator's usual drain would wait for it, and verifies that the local gates
independently prevent an ACK for a batch the moved consumer missed.

A WASM state reset adds a narrower gate without putting a lock on relay dispatch. Under a short
whole-relay publication fence, the relay atomically replaces an immutable list of scoped reset
gates. Dispatch loads that list once, compares the batch's branch fingerprint with each typed scope,
and waits only on matching gates. Removing a lease atomically republishes the list and releases its
gate. This gives publication and dispatch one total order while unrelated branches neither acquire
shared locks nor wait for the reset. A processor's unit that the reset reached looks its gate up once
among its node's engaged gates, keeps the handle and waits for the gate's end through it, as
[What Waits For A WASM Reset](#what-waits-for-a-wasm-reset) describes.

### The holds of a schedule swap

A local schedule swap replaces readers and owners of relays, so it needs those relays quiet. Every
part it stops delivers what it holds before it ends, with no limit of its own, and a part that
delivered into a relay the swap already holds would wait for the swap while the swap waited for it.
So the swap follows the rows. Before any engagement it stops the generator units it replaces and the
ingestor units whose rows reach a relay it holds. Then it goes through the stages the registry
decided, upstream first ([Execution Plans](./execution-plans.md)).
`Runtime::hold_and_stop_upstream_first` takes these steps in each stage, and what one of them
engages stays engaged until the swap publishes or has put the previous execution back:

1. It engages `ProducersAndHandOn` on the relays of the stage together and waits for their fence.
2. The owners of these relays that leave this node hand on what their buffers hold, and end.
3. It closes the routed gate of each of these relays that a part the swap replaces reads here.
4. The processors of the stage empty while they still serve.
5. The parts of the stage stop, and their error arms hand on what they batched for a relay whose
   owner leaves this node.

**An owner that leaves.** An owner ends with the swap when its unit moves to another node or its
relay is partitioned anew. The engagement holds its hand-on back, so the swap orders it to hand on
in spite of that (`RelayOwnerOrder::HandOn`). A fan-out that waits at the engagement, and every
batch after it, then goes on along the routes the relay still has. Those routes and the relay's
consumers here stay as they are until the owner has ended, so each batch reaches every reader this
node still runs. The owner reports each batch that leaves it and the moment it holds nothing, and
every batch that leaves gives the owners of the stage the time of an entity gate
(`ENTITY_GATE_DEADLINE`) again. So does every part of a batch that goes in parts, since such a batch
as a whole can take longer. When nothing leaves them for that long, because their readers take
nothing or do not answer for the parts that are out, the owners go back to serving with what they
hold, the swap fails, and reconciliation applies the change again. A reader that takes nothing while
a fan-out waits for it under a permit keeps the fence itself from completing, and the swap fails in
the same way.

**A batch another node routed here.** An owner on another node goes on routing batches here until
its node applies the change too. A part that stops in a stage takes none of them any more, and its
replacement may start only at the end of the swap. A routed delivery acquires its place in the
branch's part before taking the relay's gate permits, and releases no gate permit across a wait, so
closing the hold never deadlocks with a reader or with another node's swap. If the relay's hold is
closed when the routed batch tries to publish, it keeps its turn and waits until the hold opens
again, then selects the current local readers (going to the replacement, including across a mode
change, or back to the former reader if the swap failed) without delivering twice or refusing an
accepted batch.

A delivery into a relay partition whose owner leaves this node or whose partition count changes is
handled by the same hold order rather than refused while a swap runs. Only a node that missed a
partition-count change and still holds a batch whose key belongs to another partition refuses that
batch, which [Graceful Lifecycle 02](https://app.clickup.com/t/86bd1jrhf) tracks.

**A processor that ends.** A processor could be told to end at once, since it delivers what it holds
before it does. But a relay further down can be full because a reader takes nothing from it. The
processor would wait for room there for as long as that reader does nothing, and so would the swap
and every later change of the domain on this node, the one that repairs the reader included. So a
processor empties first, while it still serves (`Runtime::empty_processors`). Its input relays are
held by then, so only what had already left them still comes in. It hears at once that it ends, so
it no longer waits for anything that only comes after its end, such as the end of a [move of its
partition](#moving-a-parametrizer-partition) or of a [WASM state
reset](#what-waits-for-a-wasm-reset).

A processor that still restores its branches takes no input before it knows them, and for that it
can wait for the word of its partition's owner. A change of the partition count replaces that owner,
but the swap installs the next partitions only after its stages. So from its start on nothing here
waits for the word of an owner it replaces ([Settling an installed
claim](#settling-an-installed-claim)).

The swap has each of these units flush, and waits until none of them holds anything. It reads the
batches a unit has yet to take from its queues before the work the unit has in hand. A unit counts a
batch as its work before the batch leaves the queue, so reading in this order misses none. A WASM
guest that took a batch in counts as work until it has flushed after that batch or its branch has
ended, because only then has every row it kept back left it. The wait goes on for as long as
anything of the units moves. When nothing did for the time of an entity gate, a relay of a later
stage can be the reason: batches wait in it, or on their way to its owner on another node, and it
has let none of them through for that long either. Holding that relay would fail in the same way.
The swap then fails and names that relay, and the units go on with what they hold.

The time of the units and the time of such a relay are counted apart, because the relay can pass on
one more batch after the last of the units has stopped. While the swap waits, it follows each of
these relays through what the relay announces about the batches it hands on, and gives a relay that
stopped later the rest of its time. A part of a batch in parts counts there as a batch let through,
at the relay's owner here and on the way to its owner on another node. A relay in which nothing
waits is not the reason, and neither is one that lets a batch through once the units have stood
still for their whole time. The units then wait for something their end waits for as well, and the
swap goes on to end them. It logs that, with the first unit that still holds something.

**What falls due meanwhile.** A window's time, or a timeout its guest asked for, can run out while
the swap waits for the unit. Whoever goes on from the unit's state sends the result, as after any
[end of a unit](#ownership-handoff-drain-before-freeze):

- A unit that a task on this node replaces sends what falls due for as long as it serves. Its
  replacement starts only once the unit has ended, so nobody else could send it in time.
- A unit whose state goes on at another node hears that before its flush, and leaves the rest to
  that node.
- A unit whose state nobody goes on from hears that before its flush as well. A reorderer then lets
  go of every row it holds under a key that the change ends.

When the swap fails, a unit that runs on is put back on the course it had.

**What an error arm batches.** An error arm that sends keeps its records in a delivery task that
serves every unit of its part and outlives their stop. Where its relay loses its owner here, the
records have to be in the relay before that. So the swap asks the arms of such a part to flush once
the part has stopped, and waits for exactly that flush (`DomainForceFlush::flush_units`). The arms'
relays belong to later stages, so they take the records. The wait lasts no longer than an entity
gate may take. After that the swap fails, the arms keep what they have left and go on handing it on,
and the next try finds less.

**Reads of the state.** A part may need the state a relay keeps to finish its rows, so the
engagements of the stages let reads of it go on. Once every stage is done, and before anything
changes who keeps that state, the swap engages `StateReads` on all of its relays, until it ends. A
relay unit that a forced recovery takes over from another node is an exception: the swap engages
`StateReads` on it from the start. Its former node is thought to be gone, so a read of what it kept
would fail, while a read that is held back finds nothing and leaves the decision to the policy of
its dependency.

**Two nodes that swap at once.** Nodes that change from the same schedule go through the same
stages, also where nothing ends on them, and take the steps of each in the same order. The swap of
one node holds up a step of another one only from a later step on:

- A fence or a leaving owner waits for a batch at another node only once that node has closed its
  routed gate for the same relay, which it does after its own owners have handed on.
- A stopping part waits at a relay that another node owns only once that node has engaged the stage
  of that relay, which is later than the part's own.
- An owner or a part whose batch goes in parts also waits for answers to the rows of two of them.
  What holds an answer back lies further down the graph: on this node in a relay of a later stage,
  which the swap has yet to engage, and on another one only once that node has engaged such a stage.

So no two nodes wait for each other with what leaving owners, stopping parts and routed batches hand
on. A node that missed the change before this one still runs an older schedule, and goes through the
stages of that one.

Because every producer and routed delivery waits for its branch turn before taking any gate permit
and never holds a permit across a wait, two nodes that swap at once no longer wait on each other's
fences through a waiting producer or routed batch.

A part also asks the owner of its partition about the branch of each batch, and the change can be
what replaces that owner. The node installs the next owner before it holds or stops anything, so the
question finds it ([Moving a parametrizer partition](#moving-a-parametrizer-partition)).

Before stopping any source or engaging stage holds, the swap arms deferred handoffs on relay units
that stopping parts cannot deliver to directly (`Runtime::begin_swap_handoffs`):

- **Forced recovery (departed remote owner).** Every relay unit moving away from a remote owner
  arms lost-owner handoff. Deliveries destined for that departed owner — including those already
  parked in `RemoteDispatcher::wait_for_departed_owner` and the last batches flushed by replaced
  junctions, processors, reingestors, error arms, or staying graph nodes — immediately hand their
  unadmitted rows over to `DeferredOwnerDeliveries` on the relay's services (shared across
  repartitions) and unblock their producer. When each stage closes its hold, the swap also closes
  preceding routes to any former owner or removed remote consumer before waiting for the fence.
- **Planned move (`OwnershipHandoff` hold).** Every relay unit held closed by a matching pre-commit
  `OwnershipHandoff` hold (whose targets intersect the swap's reassignments, leaving stage-0 relays
  unarmed when no source stops on this node so upstream sources stay paused at the gate) arms
  planned-move handoff. When a stopping reorderer, correlator, or error arm flushes rows whose
  timers fell due after capture, both local (`deliver_to_local_owner`) and remote
  (`deliver_owner_round`) producer paths hand them over to `DeferredOwnerDeliveries` before
  entering the closed `Producers` gate, so the swap finishes without waiting on its own hold or
  contacting a former relay owner that already moved.

Each deferred batch holds an attached acknowledgement share, a `RelayDeferredAdmission` transit
guard (counted in `STOP` and domain drains via `RelayTransit::held()` without making
`RelaysFurtherDown` treat the relay as stuck), and held-memory accounting. Once the swap publishes
replacement routes (advancing `route_generation`) — and, for a planned-move batch, once the
matching `OwnershipHandoff` hold ends (`PlannedHoldRelease`) so every participant has installed the
committed revision — the drainer delivers deferred batches in per-branch FIFO order to the
replacement owner (local or remote) using `OwnerEntry::Accepted`, while post-swap producer batches
wait outside the relay's gates (and re-check after passing the gates if previously parked there)
until earlier deferred batches for the same branch have been admitted. If the swap fails and rolls
back, deferred batches stay safely held without refusal, `route_generation` stays unchanged so
planned-move batches never contact stale live former owners or restored local buffers, fenced
routing generations are reopened before holds release (`RelayBoundaryServices::reopen_fenced_routes`),
and the drainer waits without any timer for the next try's route publication, the former owner's
return (for lost-owner batches), drop or retirement, or node shutdown.

The routes of an owner that leaves this node stay open instead, because it hands on along them. The
swap withdraws the readers and subscriber nodes of every such owner before it stops or holds
anything (`Runtime::withdraw_receivers_of_leaving_owners`): the parts of an earlier stage hand the
owner their last rows long before the swap holds its relay. From then on a delivery to one of these
nodes ends once that node has failed this node's own probes for the whole
`NODE_UNAVAILABILITY_TIMEOUT`. Until then the owner also keeps a batch for a reader whose node
membership lists as gone, and sends it as soon as membership lists that node again
(`RemoteDispatcher::wait_for_departed_reader`). A node that wakes after it was frozen needs this: it
can have the change before it has heard from any other node, and nobody else holds those rows. The
reader's node may in turn have yet to list this one again. It then holds the delivery's grant back
until it does (`PeerRuns::settled`), as it does for any sender it does not list ([Held
Deliveries](interconnect.md#held-deliveries)).

**State the change leaves behind.** A forced recovery can take a unit from a node that still runs.
The unit's next owner went on from an earlier copy of its state, and what this node still adds to
that state is lost with it. A row that ended there without a refusal would count as done, and nobody
would send it again. So from its start on, the swap has nothing here confirm such a row
(`Runtime::tell_of_state_left_behind`):

- A window that another node took over refuses each batch it has yet to take in.
- A WASM processor that another node took over still runs its guest, and what the guest makes of a
  row goes out as before. It then refuses to save the guest, and with that every row the callback
  decided and every row the guest still buffers, as at any other [save that
  fails](wasm-state.md#when-a-save-fails).
- A `DETACHED` processor answers for no row, and its input relay does so in its place. Where the
  processor keeps rows it took, as a window, a reorderer, a correlator, a WASM guest and a processor
  with a `REQUIRED WAIT` dependency do, the relay's owner beside it refuses them.
- The owner of a relay with materialized state that another node took over refuses the rows it hands
  on to that state.

The next owner also sends what falls due in the copy it went on from. The unit here would send the
same result once more until the swap comes to it, so from the swap's start on it is on the course of
a unit that was handed over. Where no copy was left, or where the change gives the state another
identity, nobody else has the result, and the unit here sends it until it ends.

An owner that refuses a batch still hands it on to every reader. It keeps one more acknowledgement
share of each row, and answers that one with the refusal. Of a batch that goes in parts it refuses
only the rows it hands on once it was told. The source sends the row again, to the
node that has the state now, so another reader of the relay can get it twice, as after any takeover.
A row that nobody sends again, from a `MODE NO ACK` source or an error arm, still reaches those
readers. When the swap fails, everything that runs on here confirms rows and sends its results again
until the next try. The unit or owner reads its answer from one published value per batch
(`UnitTenure`), and a branch with a guest reads it before each save. Until a swap first tells the
unit something, that read is one atomic load.

Input can also wait in a unit that was taken away, while a grown topic moves keys: an older record
waits until the unit of another partition has taken over [what this one has of the
key](#records-of-one-key-in-two-partitions). That unit asks the next owner to forget the key. Where
no node owns the unit any more, it finds nobody to ask. Either way nothing here ends the wait, and
the unit never empties. A materialized relay is worse off. Once such records fill the bound of what
it may park, it takes nothing more in, so the relay's owner can never hand on what it holds, and
every try of the swap fails the same way. So from its start on, the swap names each unit that was
taken away and can hold such records (`UnitsTakenAway`), and the unit refuses them. That covers
every graph node that keeps something per key. A unit whose next owner took it over in a planned
move is never named, because such a move waits for these records before its change commits.

`src/runtime/swap_stops_tests.rs` runs the whole swap over a chain of two junctions and their error
arm. Each row a part, an error arm or a leaving owner holds comes out once and is acknowledged once,
also when the swap fails at one of its steps and is tried again, when a reader or the lost owner of
a relay keeps it from finishing, and when this node woke up and has yet to hear from a reader's
node. `src/runtime/remote_dispatch_receiver_restart_tests.rs` covers what ends that last wait.
`src/runtime/state_left_behind_tests.rs` swaps a window and a WASM processor out from under their
rows. `src/runtime/swap_stops_taken_away_tests.rs` fills a materialized relay with records that wait
for their key to leave, and then takes its unit away. `src/runtime/swap_stops_due_result_tests.rs`
has a window's time run out while the swap waits for the window. The Shuttle checks of the relay
owner's fan-out and of the emptying race the same steps ([Protocols and their
checks](#protocols-and-their-checks)). The three-node `live_owner_handover` Cucumber scenario moves
a processor that holds rows, and the relays on both sides of it, away from a node that still runs.
The `graceful_swap_stops` and `node_arm_changes` scenarios retry a change of two parts in a row on
one and three nodes. Every row comes out once, and its source hears that it completed. The external
chaos scenario [resumed-owner](cluster-chaos.md#resumed-owner) pauses a node of a packaged cluster
until the others have replaced it, while an error arm there holds what a junction could not process.

The three-node attached-emitter move scenario injects a stale zero buffered-batch drain report while
an owner batch is paused. That puts fan-out beside the local swap even when the coordinator's usual
drain would wait for the batch, and verifies that the local gate independently prevents an ACK for a
batch the moved consumer missed.

### Client batch admission fence

A client batch is validated before it is dispatched, and a quiesce can engage in between. The
request intake therefore first tracks the batch's ACK root with the ingestor's drain accounting and
counts the batch among the ingestor's work, and only then reads the quiesce publication. Either the
read comes before the engagement, so the drain that follows counts the batch and waits for it, or
the read observes the engagement and the batch is refused with its root resolved before anything was
dispatched under it. No batch can be dispatched after a drain concluded that the ingestor held no
admitted work. A stop's drain reads the work alone, which the batch holds until its rows are handed
to the ingestor's routes, and the drains that wait for acknowledgements read the roots as well. The
admission raises each count with a read-modify-write, and a drain reaches each count it waits for
with a read-modify-write after the engagement published, so one side observes the other in the C11
memory model, not only on processors whose read-modify-writes are full barriers.

A batch that is still being validated is not admitted, so no drain waits for it, and its ingestor's
stop ends the validation. The worker polls the stop signal beside the decoding and beside the
computation of the batch's rate-limit cost, and refuses the batch as the fence would. An admitted
batch is work a stop waits for. An enforced stop of the domain cuts its way into the graph, and the
worker then reports it as of unknown outcome, because some of its rows can be in the graph already.
A batch that costs more than its ingestor's `RATE LIMIT` can ever admit passes the same fence and
counts until the ingestor's own arms have handled its rejection. An enforced stop cuts those arms,
and the batch is still answered as rejected.

An ingestor's host takes in input nothing acknowledges by the same order, with its unit's work count
in place of a root. It counts the input before it reads the quiesce publication it takes the input
in under, and it counts a payload its pause buffer hands back before the payload leaves the buffer.
A drain that finds nothing in hand after its engagement published therefore leaves the input to the
decision that engagement published. That is enough where the decision keeps the input out of the
graph. Acknowledged input is counted the same way until its acknowledgement roots stand for it.

### When an ingestor has stopped admitting

An ingestor has stopped admitting once nothing it reads enters its graph any more. What quiesces it
decides when that is:

- A pause that buffers, drops, rejects or sheds what the ingestor goes on reading keeps that input
  out of the graph. The ingestor has stopped admitting as soon as the decision is published.
- A pause that suspends the ingestor, a planned move, a domain stop and a shutdown send on what the
  ingestor had already read. Its loop may still wait inside a read when the decision is published, or
  hold what the read just returned, and that still enters the graph. The ingestor has stopped
  admitting once every read it began before the suspension has ended.

An ingestor's loop counts each read, or each poll of a paced ingestor, before it asks its transport.
Only then does it look at the published decision, and a suspended ingestor withdraws the count and
asks nothing. Whoever suspends the ingestor publishes the decision first and reads the count
afterwards. Both sides update the count by read-modify-write, so either the drain sees the read, or
the loop sees the suspension.

A read lasts until the host has taken in everything the read returned, and ends at once when it
returned nothing. The host counts what it takes in as its unit's work before the read ends, so a
drain that looks at the reads first and at the work second misses neither. The read covers nothing
that comes after the intake: no acknowledgement, no confirmation on the transport and no wait before
another attempt, including a pre-read [`RATE LIMIT` allowance](#ingestor-rate-limit-allowances)
wait. A drain waits for the answer to a read the loop has already
[cancelled](./connector-contract.md#interrupted-reads) and for the intake or refusal of what it
returned.

Every operation that waits for an ingestor asks this one question. A domain stop, a shutdown's save,
a backup's cut and a paused domain's drain ask whether the ingestor has stopped admitting. An entity
gate, which an alteration and a planned move hold, counts the reads still underway as work of the
ingestor's unit. A paused domain also waits for the rows the ingestor took in and has not handed on,
which no acknowledgement root shows. The count wakes a waiting drain when a read ends. Counting
costs a loop two updates of one atomic word and one look at the decision for each read, whatever the
read returns. The loop of an endpoint ingestor reads nothing: a request comes to it, through the
[admission fence](#client-batch-admission-fence) above or the endpoint's own.

The Shuttle checks `shuttle_a_drain_waits_for_what_a_broker_unit_is_reading`,
`shuttle_a_drain_waits_for_what_an_acknowledging_unit_is_reading`,
`shuttle_a_drain_waits_for_what_a_polled_unit_is_reading` and
`shuttle_a_drain_meets_a_unit_that_reads_through_its_pause` hold every one of those operations to it
over both production loops, and `shuttle_an_operation_finds_a_row_on_its_way_out_of_a_read` holds
each to the order of its two looks. No drain waits for the reads of an ingestor whose pause lets it
read on, so there only the count of what the host has in hand keeps the drain waiting.
`shuttle_a_pause_finds_a_payload_in_hand_or_decides_on_it` holds the host to it: the pause
decides on every payload that a look at the paused ingestor does not find in hand. It cannot show
whether the host counts a payload before it looks at the decision. Shuttle yields at every
cooperative budget check, so there the host always sees a newer decision before it sends the
payload on. Two [memory-ordering models](#memory-ordering-models) cover the counts themselves:
`runtime.ingestor-read.suspension-fence` a read that begins as the ingestor is suspended, and
`runtime.local-drain.taken-in-row` a row on its way from its read to the unit's work.

### Endpoint request admission fence

A complete endpoint request is let in by the client batch's rule. A first look at the quiesce
publication settles a request that is kept or refused, which never counts: every fall of a count
wakes the drain that observes it, and such a request moves no work. A request that look would let in
counts among its ingestor's work and then reads the publication again, and only the second read lets
it in. Either the drain that follows an engagement counts the request and waits until its rows are
handed to the ingestor's routes, or the second read observes the engagement and the request follows
the ingestor's `ON QUIESCE` mode with nothing dispatched. A request replayed from the pause buffer
counts before the read that decides whether it is delivered now, or stays kept for the pause that
engaged meanwhile. The request counts itself, and a drain reaches the count after the engagement
published, with a read-modify-write each, as for a client batch.

### Assignment generations

A runtime-state assignment packs its generation and capability into one atomic word. A hot
operation increments the admission counter for that generation before comparing its token with the
published binding. A rebind serializes with other rebinds, publishes the successor binding, and
waits only for operations admitted under the generation it superseded. It reads that generation's
admission count with a read-modify-write, so an operation whose admission came first is waited for,
and one whose admission came later acquires the rebind's read and observes the successor binding. An
operation that finishes releases what it did to the rebind's read. Even and odd generation
counters let work admitted under the successor proceed without extending that wait.

This fence prevents a former owner from mutating or describing state after reassignment. Snapshot
capture holds the assignment barrier so its observed binding stays current for the whole capture.
Whole-state installation is authorized exclusively under its exact binding: it cannot overlap a
capture or an admitted origination. Ordinary record updates use atomic admission, continue while a
capture merely holds the barrier, and never take that barrier.

## Bounded Synchronization Outside The Open Path

Some synchronization remains after a hot operation has selected a state that explicitly requires
it:

- a quiesced ingestor, and one draining what it retained, locks only the bounded retained-payload
  buffer selected by its declared `MAX SIZE` policy: to retain a payload, to take the oldest out for
  delivery, and to end that delivery. No guard crosses an await.
- a retained payload whose unfolding finds every data-path permit held waits for one. A freed
  permit goes to the waiting jobs in the order they asked, ahead of any job asking afterwards. The
  wait is scoped to the one semaphore, holds no lock, and ends when a permit is granted to the job
  or when the ingestor's shutdown or a new quiesce interrupts it
- every live payload an ingestor hands over, acknowledged or not, waits for a place the same way,
  and so does a WebSocket endpoint frame in `MODE NO ACK`. The ingestor host registers for the
  next quiesce publication before it compares it with the decision the payload was taken in under,
  so a new decision always ends the wait, and the host then decides on the payload again; the
  ingestor's stop ends it as well, leaving its positions unconfirmed. While it waits, the payload
  counts in its unit's admitted work until a flush handed its rows to their routes, so a drain, a
  handoff and a graceful stop wait for it. The race holds no lock and no guard across an await
- a broker loop polls its transport's hold hook beside each step of its host: an intake, a replay
  or a flush, whether that waits for a permit, for memory or for the relay a route writes into. The
  loop alone owns the connector, so the hook needs no lock. The step is polled first and only its
  end ends the wait, so a step that never waits polls the hook at most once. A flush that falls due
  inside a read runs beside the read. Where the loop has to drive the transport's session and that
  flush has to wait, the loop cancels the read, awaits it, and polls the hook beside the rest of the
  flush
- what an ingestor unit's source has in hand is cut by an enforced stop of its domain, and otherwise
  only with the source's whole task, when the limit of the node's termination passes. Each unit has
  one cancellation token for the enforced stop, its cut, which the teardown cancels once, after it
  signalled the unit's stop. The ingestor host polls the token beside every intake, replay and
  flush, and a client ingestor's worker beside the dispatch of every admitted batch. The work is
  polled first, so work that completes in that poll counts as done. Work that is cut is dropped as a
  whole, which returns its place, its memory and its count. The wait has no limit and holds no
  guard. Each operation takes the token's own lock briefly as it begins, waits and ends, and only
  the giving of the cut contends for it, because one task drives a unit's source
- one processor branch serializes its own batches, while other branches remain
  independent
- accepted branch input and programs that cannot run inline wait for a permit of their CPU
  semaphore through the executor's borrowed `AcceptedWork` contract. The semaphore preserves
  arrival order ahead of later requests. The owner takes no further input while waiting, holds no queue lock across
  the wait, and preserves its processor state. An enforced teardown drops the future at once,
  returning the wait's charge and place. An inferencer obtains its queue
  place before handing its native session to a job. Logical deadlines due during the
  wait are handled before the branch takes another input. Borrowed ACK scopes renew active and
  retained rows without copying their sets; endpoint absolute deadlines keep their existing
  meaning, and a window holds no acknowledgement to renew. An enforced stop ends the branch without
  queuing STOP and joins its task, and a graceful stop waits for both however long they take
- one already-resolved histogram series serializes its bounded accumulator update, once per
  recording: a batch's delivery latencies arrive as one folded recording, so the lock is taken once
  per batch; counter series are atomic
- one inbound relay attempt serializes its small receipt, admission, rejection, and cancellation
  transition within the interconnect's quotas and deadline
- snapshot construction and state installation serialize per placement, off the row path
- writes of one WASM branch's saves follow each other on the one permit the branch's state owns, off
  the record path, each bounded by the storage job before it; see [Periodically snapshotted branch
  state](#periodically-snapshotted-branch-state)
- the state store's durability barrier lets one writer at a time run a storage
  synchronization for every writer waiting, through one atomic runner slot and a ticket watermark;
  it holds no lock across that wait, and the synchronization runs as an ordinary blocking call on
  the runtime's blocking threads. The round of a synchronization belongs to the storage job that
  flushes: it frees the runner slot and
  records its outcome when that job ends, so a writer that stops waiting neither frees the slot
  while the flush still runs nor loses a failed flush
- one placement's replication changes its announcement, its replicas' reported progress and the
  handover between its announcers under a lock scoped to that placement, taken by its originator,
  its one announcer and its replicas' acknowledgements, and never held across an await; see
  [Checkpoint replication](#checkpoint-replication)
- the saves asked of one group of checkpoint writers, those of one placement or of the branches of
  one processor unit, change under a lock scoped to that group, taken by whoever asks and by each
  writer that answers, and never held across an await; see [Saves on request](#saves-on-request)
- the owner's announcements pending for one branch-keyed entity on a replica are added to under a
  lock scoped to that entity, one newest announcement per branch, and taken all at once by the
  entity's one replica task, never across an await; see [Replica catch-up](#replica-catch-up)
- an ACK root locks only its single terminal sender transition
- a Kafka consumer-group ingestor's rejected-partition floors and the partitions its read hold paused
  sit behind one lock per consumer, taken once per rejection, once per acknowledged batch while a
  floor is outstanding, as a rebalance is taken and applied, and as a hold starts, pauses or resumes
  the consumer, never across an await or a driver call that waits on the broker; see
  [Kafka ingestor rejection floors](#kafka-ingestor-rejection-floors)

These sites are accepted for the contract and bound named above. A lock that merely makes shared
state convenient, protects immutable configuration, or repeats registry discovery on every batch
does not belong in this category.

The [simulated relay fault checks](./interconnect-simulation.md#relay-reconciliation-and-cancellation)
drive the production receipt, admission, and cancellation APIs through authenticated connections.
They synchronize on the received Arrow batch and verify the same attempt cannot be admitted twice
after a lost reply. Cancellation before grant and while receipt or reconnection is unresolved must
win the attempt's existing admission fence before the runtime can admit it. A cancellation after
admission returns the admitted outcome.

The senders of a branch wait for a place in the branch's part of the relay, which keeps one line for
them. A freed place goes to the sender that has waited longest, and only that one wakes. The place
is taken from the moment it is granted until every reader here has taken the batch and its delivery
to every other node that reads the relay has begun. A sender that gives up returns its place or its
turn exactly once. A reader that leaves gives up what it had not read, so no sender waits for one
that will not come. A changed capacity applies in place and discards nothing. After a reduction the
next sender gets in once the part holds less than the new capacity.

The step that stores a batch reads the readers and counts one acknowledgement share for each
attached one, so the shares always match the deliveries. A reader that registers meanwhile receives
later batches only.

### Standalone weighted relay channel

`nervix-relay-channel` supplies the line of places and the readers' inboxes that every relay part
uses. It also supplies a shared broadcast log with a byte budget, which no relay uses. Callers of
the log supply positive weights and opaque, stable reader identities.

A producer asks asynchronously for its item's whole weight before publishing it
synchronously. Both granted reservations and unread items count against the capacity.
The final reader of an item releases its charge. The send keeps its prepared item until
it publishes. Cancelling it before publication drops the pending item and returns any
granted charge. An oversized request returns an error, and a request that could
fit goes to the back of the waiting line. The oldest eligible request gets the next
reservation when its whole weight fits, even if there is room for a smaller request
behind it. A capacity reduction can leave previously charged weight over the new
limit. New grants wait for enough room under that limit, and requests now too large
return their item with a size error. The waiter line uses an intrusive list with one
granter at a time and wakes the individual senders whose outcomes change. When a
grant takes the entire byte limit, returning an item's charge can also wake a bounded
group of followers so the runtime can overlap scheduling with publication. The next
follower can reschedule itself once. Each send stays pending until it receives its own grant.
Grant order follows arrival at that line. Publication order follows the tail exchange,
so producers that already hold grants may publish in either order.

The producer prepares a reusable slot, atomically exchanges the tail for that slot,
and links it from the previous tail with a release store. The exchange orders concurrent
appends. The link makes the item visible to readers. A producer paused between those
two synchronous steps can delay a reader at that position while later producers
continue linking their entries. Reads at the gap report pending publication. A reader
reports the end of a sealed log only after all admitted appends have finished and it has
rechecked the link. Slots live in reusable blocks. Sender creation obtains the first
block, so a parked sender can publish its first grant without allocating. The last
reader to advance to the next slot releases the previous one. The tail stays live until a successor makes
that release possible or the log is dropped.

Membership changes seal a log and give later publications a new log with the new reader
set. A sender keeps a reference to its last publication log and refreshes it when it
observes a seal. Readers and the controller own the links between generations. Joining
starts a reader in the new log. Leaving gives up its unread shares in the old logs.
At standstill, the owner can hand out retained items, their exact charged
weights, and the reader positions. Rebuilding retains each known reader's position,
including when retained weight is above a shrunken limit. Admission can be stopped
for this hand-out without recording the restored channel as permanently closed.

The [registered reference property](./property-testing-and-fuzzing.md#behavioral-properties)
checks the full retained state against an independent model. The Loom models exercise
the production atomics for link visibility, retirement, seal completion, charge
publication and wake-up. The Shuttle checks exercise the async entry points, including
a delayed link with another producer completing ahead of it.
The registered [Kani proofs](./kani-proofs.md), `just test-kani relay`, check the synchronous
budget decisions for every input within their stated bounds: the order in which a charge refuses
(closed, no readers, oversized, then waiting, including after a shrink) and the exact weight a
grant adds, which states the inline budget word carries and its field layout in both directions,
the decisions the writer makes on that word without decoding it (a reservation, the first queued
request's grant with a returned charge, and a returned charge with and without deferral), and the
publication keys' layout, their separation from the inline tag and their retirement at the last
generation. They make no claim about publication order, fairness or waiting, which the models and
checks above cover.
`just test-relay-channel-mutants` checks that deliberate changes to admission, refund,
delivery, reclamation and restoration fail their ordinary tests. Miri checks the same
ordinary tests for invalid memory access and leaks.

### Staging room

`nervix-staging-room` decides who gets the disk room of a node's staging area. [Staging
Room](./backup-and-restore-architecture.md#staging-room) describes who takes room, for how long, and
in which order it is given. Saves, state copies, backups and restores take room; no record, batch or
acknowledgement path does.

One lock holds everything the area knows: what files hold, what operations were promised, and who
waits. Each call changes it in one synchronous step, and the same step settles who is given room
now. No guard crosses an await. The step releases the lock before it wakes the requests it granted,
and before it drops a copy that has to make way, because dropping a copy removes its file and gives
its room back through the same lock.

Every request that waits has a one-shot channel of its own, registered in the step that made the
request, so no grant falls between the two. A caller that stops waiting withdraws its request, and
if it was granted meanwhile, the next one gets the room. A copy that is kept only while nobody needs
its room is dropped by the call that makes that necessary. Dropping one copy can make another one
necessary to drop; the call that already drops copies takes that one too, so the drops never nest.

The registered Shuttle checks drive the public owner through a withdrawn wait that races its grant,
a copy that begins to be kept while somebody waits for its room, two copies given up from two sides,
promises whose room was lent, and a promise called in beside new borrowers. Every request gets its
room in every explored schedule. The [Kani proofs](./kani-proofs.md), `just test-kani staging-room`,
cover the arithmetic at every size, and the registered `staging-room-decisions` property compares
whole histories with an independent account and requires that no request still waits once everything
that can end by itself has ended. The lock orders every access, so the crate makes no
memory-ordering claim and has no Loom model. Deloxide tracks the lock of the area and the one of
each kept copy, which no path holds together; the one-shot channels are outside its detection.

## Failed Authentication Pacing

The control plane's authentication owner keeps one access-ordered `ExpiryMap` of failed names
behind an async mutex. A bucket holds governor's theoretical arrival mark. Its decision is made from
one selected monotonic instant through governor's synchronous state-store interface; waits use the
primitive boundary's timers. Credential verification and quota sleeps hold no map guard. A name
with an outstanding quota therefore delays only its own attempts.

Each admission operation may reclaim one oldest bucket whose quota has fully replenished. An
operation adds at most one bucket, after a judged refusal. If the oldest bucket still holds debt,
its last access was within a complete burst-recovery horizon, and access order places every other
retained name within that horizon too. Reclaiming one full bucket before an insertion keeps the
stored count from growing while stale entries remain; growth is limited to the largest recovery
working set and live attempts. An active bucket is never displaced by a spray of other names.
Success removes only that name. An admitted attempt shares the bucket's immutable key allocation
as its receipt. A refusal skips a second charge only when pointer identity names that same active
bucket; success or full recovery gives a fresh bucket a distinct allocation. No reference-count
ordering is involved. Node teardown drops the owner and its volatile state.

These are call-admission accesses. The async mutex and timers are outside Deloxide's tracked
thread-blocking locks. Owner tests and public one- and three-node authentication scenarios verify
the policy and its waits. The bounded `authentication-quota-clock` property compares every quota
decision, exact wait and complete arrival mark with a persistent governor limiter. The expiry map's
operation-sequence oracle and Miri qualify its relinking and allocation lifetimes.

## Ratchet And Review

`just ratchet`, `just validate` and `just validate-ci` require the pinned compiler's Nervix
source diagnostics to pass across the complete declared matrix. Finite API recognition lives in
`tools/nervix-lint/report/src/rules.rs`. Architectural contracts live with their source owners;
generated inventories under `target/` are evidence, never approval inputs. Other structural
ratchets retain their own checked-in counts.

The compiler recognizes resolved Mutex, RwLock and DashMap acquisitions through aliases,
re-exports, dereference adjustments, UFCS and selected trait implementations. Borrowed reads,
mutating and try operations, and iteration remain visible. Ordinary collection entries,
held-guard entries and I/O do not acquire a recognized lock. Borrowed DashMap iteration acquires
lazily; consuming iteration owns its storage. Authored arguments remain checked through external
macros, including operation expectation macros.

### Bounded Executor Queue Fence

The bounded executor keeps the jobs waiting for each CPU semaphore in the order they asked, in
`crates/execution/src/cpu_semaphore.rs`, and the jobs waiting for the consensus store's ordered lane
in `crates/execution/src/workers.rs`; nothing bounds how many wait. Semaphore permits and
independent memory pools resolve once from node capabilities before construction; [Execution Capabilities](node-settings.md#execution-capabilities)
owns their derivation and overrides. Configured client producer/consumer capacities retain their
existing atomic admission and wakeup owners. Capacity selection adds no shared cross-semaphore gate.
On the ordered lane, submission, cancellation of an exact queued job, next-job selection and the
worker's idle transition acquire the lane's mutex. This is an execution-admission protocol keyed by
the one lane, with its single worker as its bound. Each acquisition inserts, removes or
selects one entry. Callback execution, job destruction, memory and semaphore release, and result or
start notifications run outside the fence. A callback can submit work or read its executor without
re-entering a held queue lock.

The lane's active worker drains admitted successors directly. Submission and returning the active
place share the fence: either the worker sees the new job or the submitter claims it, with no
unobserved interval between deciding the queue is empty and publishing idle. Queued cancellation
removes the exact monotonic admission identity; after selection it raises the existing cancellation
signal and leaves the charge with the running job. The queue uses an ordinary ordered map under
this fence, registered in the concurrent-map ledger as a retained bounded admission protocol;
there is no recurring graph lookup. Interrupted-worker cleanup takes the queue under the fence
and destroys its entries after releasing it.

Deloxide tracks the fence in every diagnostic selection, including the registered management
responsiveness and materialized restore workloads. It does not track async semaphore waits,
oneshot delivery, simulated scheduling or the cancellation atomic. Existing cancellation Loom
models retain that publication claim. The execution Shuttle checks retain ordering, exact
backpressure, immediate queued charge release and running charge ownership, and
`shuttle_submission_racing_worker_exit_never_strands_an_admitted_job` explores the submit/drain
boundary through the production pool. The ordinary owner regression drains a backlog while its
submitter futures remain unpolled. A job's panic ends the process, which only a real process can
show: the real-process panic scenarios cover a job behind a CPU semaphore and on the blocking
threads.

### Source contracts

Gate annotations with `cfg_attr(nervix_lint, ...)`. Only the isolated analysis driver registers the
`nervix` tool and enables that cfg; ordinary stable and browser source needs no unstable feature.
Contracts use the narrowest meaningful function, trait, type, impl, module or crate boundary:

```rust,ignore
#[cfg_attr(nervix_lint, nervix::context(recurring, reason = "one callback per admitted batch"))]
fn process_batch() { /* retained execution state */ }

#[cfg_attr(nervix_lint, nervix::context(bounded,
    reason = "the retained grant serializes its terminal transition",
    key = "one admitted relay grant", bound = "one synchronous transition; no guard across await"))]
struct GrantState { /* retained bounded state */ }
```

`recurring` identifies record, batch, frame, acknowledgement and steady poll execution.
`lifecycle` identifies installation, replacement, snapshot cadence and teardown. `observer`
identifies observation outside execution, and `outside` names an edge or harness outside this
rule's data plane. `bounded` remains recurring but permits the explicitly described retained
protocol; its reason, identity key and capacity or deadline are required. These are reviewed
architectural assertions, not proofs of exclusive ownership, bounded waiting or runtime cadence.

An explicit callable contract wins over defaults. An implementation inherits its trait method's
contract before its impl/type or lexical defaults; a recurring trait method's override remains
recurring or names a bounded protocol. A type contract applies to its implementations. An `extern`
block holds no contract, so a foreign function or static takes those of the module that holds its
block, in its own crate and through crate metadata alike. Duplicate,
conflicting, malformed and misplaced annotations fail. A binding whose initializer owns exactly one
anonymous body can supply that body's context: use it when a constructor installs a recurring task. Nested task bodies
still require their actual entry contract.

The compiler re-evaluates supported local call edges and closure/callback bodies to a fixed point.
A recurring caller makes an unannotated local helper recurring, including one in a lifecycle module.
An explicit lifecycle callable is an installation boundary: entering it from recurring execution
emits `nervix::lifecycle_call`. Callee and trait contracts survive cross-crate metadata and renamed
imports. During recurring execution, unresolved generic, dynamic trait and function-pointer
application calls require a callable/trait contract or `nervix::dispatch(reason = "...")` on their
owning callable; a cold module default is insufficient. A dispatch contract states the external
driver or callback boundary; it does not exempt compiler-visible local callback bodies or acquisitions.

The prepared-content length trait declares recurring execution: payload ownership transitions read
the retained encoding's length without allocating or acquiring synchronization. The recording test
host's snapshot method is an observer used by assertions outside emitter execution; its append and
subdivision callbacks retain their bounded recurring contracts.

The NATS stream metadata visitor carries this contract on its field helper: a synchronous callback
projects the borrowed delivery metadata into the requested scalar sink. Its per-visit `OnceCell`
is stack-local, and the compiler continues to analyze each local projection body.

The MySQL insert builder and the Postgres table name builder carry a dispatch contract for the
vocabulary's opaque iterator over at most two immutable table-name parts, with at most 128 bytes
across them. The boundary is
borrowed string traversal; local SQL quoting callbacks retain their recurring-execution checks.
Statement construction reaches no internal runtime acquisition.

The Snowflake connector carries one in three places. Its value readers choose by the run-time type
of a mapped Arrow array how its cells are read, hand each element of a mapped list to their caller,
and let Arrow compute with a decimal in the width its array has. An insert takes its rows, and the
values of each row, from an iterator of its caller. The SQL API's answer goes to a function of its
caller, which only reads what is held in memory. The host's row writes carry one for the choice of
the rows that a divided write keeps, and the store of retained payloads for the value an attempt
builds from each of them. The callbacks themselves keep their recurring-execution checks.

The list of a processor unit's running branches, which a count of its state asks for, carries a
dispatch contract for the branch registry's opaque iterator over a unit's instances. The unit task
walks its own registry once per count, bounded by its branches, and the walk acquires nothing. It
lists live branches only: a key the unit released during a partition transition is reported by the
unit that claims it. A page of rows asks for one branch by its key and walks no registry.

Local iteration and polling implementations remain call edges. Generated `await` polling is the
Rust scheduling protocol, rather than a separate application callback diagnostic. Synchronization
inside external libraries, opaque external future implementations and unsupported whole-program
relationships remain outside the recognizer's claim. The checker supplies no universal ownership
or effect proof.

### Resolved architecture boundaries

`nervix::layer(kind, reason = "...")` states the exact documented crate/module, type, trait, impl
or callable owner: primitives, connector_declarations, vocabulary, language, engine, decisions,
data_plane, control_plane, edge or harness. The narrowest contract wins; associated implementations
inherit explicit trait metadata and impl-self contracts. Contracts survive compiler metadata and
move with their source owner.
An unrelated trait module default cannot replace an implementation body's lexical owner.
An engine that receives validated plans also declares `nervix::input(plans, ...)`; general
infrastructure is not presumed to execute graph plans. A driver-free connector declaration crate
declares `nervix::layer(connector_declarations, ...)` and `nervix::connector(declaration, ...)`;
`nervix::connector_dependency` admits connector declarations in inner layers and decisions while
refusing `nervix::connector(implementation, ...)` in primitives, connector declarations,
vocabulary, language and decisions, and refusing engine crates in connector declarations.

`nervix::value(model|name|cluster_access|host_handle|client_config_entry|client_config_key, ...)`
classifies exact semantic ADTs or traits.
The current configuration Model union, shared name vocabulary, cluster observation capability,
connector host handles, and client-configuration entry and declared-key types carry those roles.
`nervix::model_in_data_plane` rejects the configuration union in data-plane and plan-consuming
interfaces or bodies, including normalized generic containers, aliases, constructors and patterns.
`nervix::undeclared_client_config_read` refuses direct `ClientConfigEntry::key` inspection or
destructuring and ad-hoc `ClientConfigKey` construction inside non-harness
`nervix::connector(implementation)` code so every connector reads settings through
`ClientConfigReader` and its declared key constants.
An ordinary user type called Model or a struct with its own `key` field has its own meaning. These
checks do not treat every vocabulary field or schema descriptor as a configuration Model.

`nervix::parser_dependency` diagnoses resolved language definitions outside the language, edges and
harnesses, including imports, type/trait references, qualified calls and methods. A separate
source/manifest validator retains the owning crate's import path before cfg selection, including
renamed dependencies, inactive module imports and authored macro tokens. It derives language
packages and consumer ownership from source contracts and Cargo/module declarations. Approved plain
primitive and vocabulary re-exports keep their actual semantic owner; importing from a language
crate still requires an allowed provenance owner even if resolution reaches a plain value.

The complete [architecture rule matrix](architecture-enforcement.md) separates these resolved
contracts from compiler-independent source properties. Integer/Duration clamping and
Option/Result control-flow diagnostics use the same source-local exception machinery and legal
configuration coverage; they do not classify a custom method by its name. Their serial analysis
does not supply concurrency execution evidence. Explicit Result branches preserve the same
reports and delivery outcomes when a caller expands an adapter sequence.

`nervix::cluster_await` diagnoses future-returning access on the classified cluster capability or
trait when awaited from recurring data-plane execution. It follows the existing supported local
helper/callback graph, selected concrete methods, UFCS, async closures, awaited expression wrappers
and simple local future-binding chains. A local I/O await has no cluster role. A lifecycle cluster
read remains lifecycle work. Dynamic/generic application dispatch needs its existing source effect
contract; opaque external future implementations, arbitrary stored-future relationships and
whole-program effects are not inferred. Execution graphs and recurring reachability are conservative
within the declared local graph; annotations are reviewed architectural assertions.

`nervix::undeclared_host_service` diagnoses a call, a qualified call or a function reference that
resolves to a method carrying `nervix::host_service(<service>, ...)` when the narrowest
`nervix::host_services(...)` contract of the calling owner does not list that service, or when no
such contract covers the owner. The narrowest contracted function, impl, type, module or crate
decides, and a narrower contract replaces a wider one instead of extending it. An owner whose
nearest `nervix::layer` contract is `harness` is outside the rule and declares nothing. A method of an
unrelated type with the same name carries no contract and reaches no host service. A public method
with a receiver on a type marked `nervix::value(host_handle, ...)` must name its service, which
`nervix::invalid_contract` enforces at the method. The rule follows resolved definitions through
aliases, re-exports and crate metadata; it does not follow a service value after its accessor
returned it, so a connector that passes the resolver it took to a helper has already declared the
reach where it took it. [Host handles and declared
services](./connector-contract.md#host-handles-and-declared-services) owns the handles, their
services and where a connector declares them.

`nervix::node_identity`, `nervix::installed_state` and `nervix::state_contract` implement the exact
identity and representation contracts in [Typed States](./typed-states.md#source-owned-identity-and-installation-contracts).
All seven architecture diagnostics use the same normal lint levels, exact-operation expectations and
complete current configuration evidence as synchronization and failure rules. No count, product
owner catalog or source-review hash grants permission.

### Diagnostics and reviewed exceptions

`nervix::sync_acquisition` diagnoses an acquisition on ordinary recurring execution.
`nervix::unknown_effect` diagnoses an acquisition without a context or an unresolved application
call reached from recurring execution. `nervix::invalid_contract` rejects contract and exception
errors. The lints use ordinary Rust warn/deny/expect levels; the required gate also rejects unresolved Nervix warnings.

The driver also emits the resolved failure-contract, outcome-discard and panic diagnostics
described in [Errors And Diagnostics](errors-and-diagnostics.md). Their exact error/return
classifications use `nervix::error_boundary`; execution-context inheritance does not classify
an error or exempt a failure. All diagnostics share the same one-operation expectation checks
and complete configuration evidence.

An admitted lifecycle phase is stated at the exact operation that enters it:

```rust,ignore
let branch = nervix_primitives::expect_lint!(nervix::lifecycle_call,
    "the missing branch is installed once under its branch key and incarnation \
     before batch dispatch",
    template.instantiate(runtime_handle, domain, key.clone(), incarnation));
```

`expect_lint!` puts a normal reason-bearing Rust expectation on one binding, evaluates the
operation once and returns its value. It supplies stable syntax and introduces no runtime policy,
allocation or lock. A direct gated expectation on one operation binding works too. A lifecycle
call admitted only during first installation or terminal teardown explains that phase and its
concrete lifetime in this form, and retained repair debt names its owning task in it. Blanket allow, undocumented or broad expectations,
lint caps and unfulfilled expectations fail. The checker counts distinct HIR operations against
Rust's effective expectation identity, including macro expansion; widening a binding to cover a
second operation fails even when Rust would regard the expectation as fulfilled.

Task handles remove recurring status, freeze, metric and checkpoint lookups. Ingestor readiness,
relay channels, buffered error delivery, domain selection and transport leasing use retained handles
or immutable publications. Materialized writers own their mutable branch records and readers
retain per-relay publications. Remote acknowledgement rows and admission waiters use fixed routing
positions with exact generations; authenticated connections retain bounded peer protocol owners.
Replica catch-up retains the entity's
lifecycle handle, assignment slot and its own record of each branch. Replication frames,
synchronization and listing requests select published state handles; announcers retain their route
and assignment slot. Their runtime registries handle installation, replacement and teardown.
A session's clock delivery retains the observer its attach resolved and reads only that observer's
lifecycle publication and progress watch. Accepted progress reaches the runtime's domain registry
once per report and then compares and replaces inside the watch, and an attach waits on the
committed-domain installation count rather than returning to the registry.
Bounded retained placement progress remains explicitly documented. Testing fault selectors name
their exact emitter, ingestor, domain/branch, checkpoint window or acknowledgement link and finite
read/removal steps; they release map guards before a scenario-controlled pause. These contracts
describe test selection, not a product wait deadline. The executor-saturation lookup belongs to
testing fault control. The [concurrent map inventory](https://github.com/nervix-io/nervix/blob/main/tests/concurrent-map-inventory-ledger.md)
records the runtime ownership review; source contracts and expectations are the executable policy.

The console's uncertain-command reply fixture uses a testing-only domain/query map after command
execution. It substitutes three replies and retains at most four execution references, releases
each map guard before queuing the reply, and drops the map with the scenario's injector. Its
DashMap accesses and browser timers are untracked by Deloxide. The browser retry queue has one
task owner; deterministic owner tests and public one- and three-node scenarios check its ordering,
backoff and retained session attachments.

The orphaned-pause fixture's `OrphanedDomainPauses` owner retains one test-only entry per domain. An
admitted model command claims it before preflight, releases the map guard before proposing the pause
under its mutation lease, and records delivery only after consensus confirms the pause. An
unconfirmed test proposal rearms the entry and fails the fixture request, so its delivery assertion
distinguishes that failure from the pause-recovery regression. The public scenario reads the
retained delivery observation; its injector's drop disposes the map. These accesses are outside
ordinary builds and recurring data-plane paths, and DashMap internals and the asynchronous consensus
wait remain untracked by Deloxide.

Conditional orphaned-pause recovery observes `active_domain_alters` once on a typed paused-domain
refusal, after the command's durable progress recheck. It releases the map observation before
awaiting consensus and acquires no alteration guard. Consensus serializes the exact mutation-fence,
restore-gate and same-domain transaction checks with the status change. The registered consensus
Shuttle checks drive this production applied owner against transaction adoption, unfenced reconcile
and a replacement lease. They explore these application orderings; they do not model a network or
reference-count ordering. Deloxide can observe blocking acquisition in the surrounding lifecycle
path but cannot prove the asynchronous proposal or DashMap protocol.

### Complete analysis and qualification

The isolated tooling workspace uses `nightly-2026-11-21`; product builds use stable. The twelve
configurations analyze ordinary workspace libraries/binaries, the browser's wasm32 library and
binary, the server's testing capability, server/interconnect/primitives under Shuttle,
server/consensus/primitives under Loom, interconnect/primitives under Turmoil, and, under each of
the `deloxide`, `deloxide-order` and `deloxide-stress` diagnostic variants, the primitives,
deadlock, paced-simulation and server libraries, with the primitives, paced-simulation and server
binaries in a configuration of their own. Under those variants every blocking acquisition resolves
to a tracked adapter that the rules recognize as the lock it wraps. Turmoil's runtime cfg comes only from its just recipe,
which preserves the parent's diagnostic mode. Compilation supplies no concurrency execution
evidence. Test targets and undeclared feature combinations are not claimed.
Mandatory source/manifest checks retain import provenance, inactive cfg and authored macro checks.

Cargo artifacts, complete side reports and declared roots must agree, including when there are
zero sites. Reports retain every owner, configuration and expansion instance; generated target
and external source sites are exclusions. Completion identities cover current source and
annotations, Rust rules, compiler, driver, validator, locks, dependency declarations, Cargo
configuration, diagnostic mode and relevant flags. Source changes during a run fail. The workspace
wrapper nests beneath configured kache. Missing reports establish a new supported cache namespace
and rebuild only isolated authored artifacts; the gate preserves `RUSTC_WRAPPER`.

`just test-typed-ratchet` qualifies APIs and source diagnostics in the legal modes, ordinary Bolero
properties, stable gated syntax and paired Rust API doctests. `just qualify-typed-ratchet-cache`
qualifies fresh/Cargo-fresh runs, an actual kache dependency hit, changed inputs, missing and
interrupted output, and two worktrees. Cache qualification keeps its verdict outside native
coverage. The instrumented compiler-fixture producer includes its paired fixture doctests;
product API doctests and modeled fixture checks finish outside instrumentation. Native coverage
uses the matching LLVM tools and records the driver executions that ran. Sanitizer campaigns follow
the shared Bolero label policy.
Calibration, measured cost and complete generated evidence belong on
[Typed Ratchet 02A](https://app.clickup.com/t/86bcau18u).

Use the generated listing during review:

```text
just typed-ratchet --show
just typed-ratchet --configuration shuttle --inventory
```

Partial selections and warning-mode inventories identify their diagnostic/matrix scope explicitly;
they cannot satisfy the required full diagnostic gate.

For every new or moved site and every shared-map access, the reviewer
establishes all of the following:

1. **Frequency.** Trace its callers and decide whether it can run per record, row, batch, remote
   frame, ACK share, or steady poll iteration. A site on one of those paths is rejected unless it
   is an ordering fence or bounded protocol described by this chapter. Registration, first
   installation, replacement, teardown and observer reads are cold and are classified as such,
   separately from the recurring path.
2. **Owner.** Identify the one component that changes the state. Immutable reconfiguration uses a
   whole-value publication, a scalar uses an atomic, a stable dependency is bound when the task
   starts, and branch-local state belongs directly to the branch task. An ordinary collection that
   one owner holds, and its `entry` API, are not synchronization and need no justification.
3. **Lookup behavior.** A steady path does not look an established value up in a shared map, with
   `entry()` or with a borrowed `get`, `contains_key` or iteration, all of which take a shard lock.
   It retains the handle resolved when its task, branch, channel or attempt was created. `entry()`
   belongs to a cold or racing installation whose single-winner property is part of the contract.
4. **Fence contract.** An allowed ordering fence or bounded protocol names the order it preserves,
   the exact key that limits its scope, the capacity or deadline that bounds waiting, and whether
   any guard crosses an await. Unrelated branches, relays, destinations, or assignments must still
   progress.
5. **Lifecycle separation.** Startup, registration, schedule application, snapshot sealing, and
   teardown may synchronize with their peers, but their guards must not leak into a hot callback or
   be held while awaiting data-plane work.
6. **Mechanical result.** Run `just ratchet`. An acquisition on recurring execution, an unknown
   effect or a lifecycle call from recurring execution fails it as a `nervix::` diagnostic at the
   operation. Repair the owner, or state an admitted lifecycle phase with the narrow expectation
   described above. No count governs synchronization, and renaming a method or moving a file is not
   a repair.
7. **Inventory.** Record a new concurrent map, or a changed frequency or disposition of an existing
   one, in the concurrent map inventory in the same change.

Installation-only fields declare their lifetime at the owner. The resolved installed-state rule
rejects replaceable read-write locks in that representation, while an optional name/shared handle
with an unstated lifetime requires explicit review. The current publication or one-time primitive
must express the actual owner; type shape alone cannot establish a write-once lifetime.

## Primitive Selection

[Execution Primitives](./execution-primitives.md) owns the shared primitive surface, its complete
per-mode matrix, feature and target selection, authored-source scope, and unmodeled, blocking-work
and thread-creation permissions. Every synchronization owner in this chapter obtains its
primitives there. The boundary selects mechanisms; the source contracts and production-owner
checks below establish what a caller may do with them.

## Diagnostic Deadlock Detection

The temporary CI execution policy disables all Deloxide execution, including the diagnostic
evidence probes, primitive conformance and documentation checks, labeled lanes and diagnostic
Chaos images. Labels, schedules, manual dispatch and reruns cannot re-enable them; that requires
an explicit user decision. Ordinary report-tool diagnostics still run. Local diagnostic commands
and their inventories remain available for targeted investigation. The
[coverage contract](./coverage-reports.md) records the resulting CI producer selection and its
qualification gap without weakening ordinary report integrity or the complexity gate.

The resource-source-discovery workload exercises resource publication, a pending replica and
installation once source visibility resumes, followed by a lookup of the replicated file. Its
active, order and stressed records name the consensus-storage and cluster lifecycle owners it
reaches. The scenario's command-pause map, watch observation and source filter are test-only and
outside Deloxide's tracked locks; they establish the public interleaving directly. No data-plane
lock, memory-ordering protocol or production wait-and-notify mechanism changes.

The resource-upload-publication workload reaches the recovery caller on one and three nodes: it
refuses publication after installation, lets reconciliation read the matching local manifest and
publish that copy, and observes the original upload complete with one version. Its active, order
and stressed records reach the same consensus-storage and cluster owners. The scenario's refusal
map and watch remain outside tracked-lock detection; the public assertions establish that recovery
took up the refused upload before the client's retry could supply the archive again.

The backup cut diagnostics scenario exercises capture-budget expiry and resumption on one and
three nodes in the active, order and stressed-restore Deloxide selections. Its pause-application
outline holds every node's wait for the paused revision, so the cut's deadline ends the
coordinator's own application of the pause and the resume runs through each node's runtime
installation and reconciliation while those waits are still held; the deadline only drops a wait,
and adds no lock. The coordinator's phase measurements are task-owned administrative state and add
no synchronization. The existing capture and cleanup paths retain their tracked-lock coverage;
phase timing itself establishes no interleaving or memory-ordering guarantee. [Backup And Restore Architecture](backup-and-restore-architecture.md#observability)
owns the diagnostic contract.

The test-only backup cut registry releases its watch-held lease, committed-pause, pause-application, drain and
capture gates before clearing the map during scenario cleanup. Existing borrowers observe release;
later cuts encounter no gate. Gate-owner tests with a paused clock cover waiting cuts, timed holds
and later arrivals, the pause-application gate holding only revisions that pause its domain, and
cleanup at every boundary. The supervised failed-body Cucumber fixture reaches the lease and
capture boundaries on one and three nodes and requires every node to stop while every body retains
its failure. These watch channels and concurrent-map accesses are outside Deloxide's tracked locks.
This harness cleanup adds no data-plane synchronization or memory-ordering claim; [Integration Test Lifecycle](./integration-test-lifecycle.md#what-cleanup-releases)
owns its supervision verdict.

The committed-pause gate holds only the cut coordinator after the replicated pause completes;
reconciliation remains free to install that revision. The elapsed-cut outline checks the
installation refusal and resumed domain. Paused-clock owner tests exercise available and held
installation slots, including a deadline expiring between polls before its rounded timer tick.
These async waits add no tracked lock or memory-ordering protocol; Deloxide covers the surrounding
lifecycle through the registered ordinary and stressed backup scenarios, not the timer's polling
order itself.

A diagnostic node selects the `deloxide` mode. The `deloxide-order` feature adds historical order
instrumentation to that same mode, and the `deloxide-stress` feature adds Deloxide's bounded
scheduling disturbance to its active-only selection; neither is another execution mode, and the two
cannot be enabled together. Ordinary builds keep their primitive reexports and contain no detector.
Build the diagnostic node with `just build-diagnostic-server [deloxide|deloxide-order|deloxide-stress]`;
its target directory is separate from the ordinary server.

| Selection recorded in evidence | Compiled order instrumentation | Runtime order checking |
| --- | --- | --- |
| `ActiveOnly` (`deloxide`) | absent | disabled |
| `OrderAnalysis` (`deloxide-order`) | present | enabled |
| `OrderInstrumentedActiveOnly` (`deloxide-order --deadlock-active-only`) | present | disabled |
| `StressedActiveOnly` (`deloxide-stress`), with its stress configuration | absent | disabled |

Runtime disabling does not recover an ordinary or active-only fast path. The pinned Deloxide
1.1.0 graph build enters its global detector even on uncontended mutex and write acquisitions.
Reads enter that detector in either diagnostic build. The order build also tracks actual guard
lifetimes locally, including when runtime checking is disabled, so active self waits remain
observable. No timing from these builds is ordinary product performance evidence.

**Measured cost.** A same-host comparison on Nervix's Kafka filter-map workload measured the
diagnostic selections against the ordinary build. These are results for that workload and host,
not a throughput or latency guarantee for other graphs.

| Selection | Observation against the ordinary build |
| --- | --- |
| `ActiveOnly` | Throughput and delivery latency matched ordinary execution; peak memory was 15% higher. |
| `OrderAnalysis` | Throughput was about 41% of ordinary; its delivery latency followed the resulting backlog. |
| `OrderInstrumentedActiveOnly` | Throughput was about 58% of ordinary even with runtime order checking disabled. |
| `StressedActiveOnly` | Throughput was about 39% of ordinary. |

Clean processes produced 124 to 156 bytes of evidence each, with no added logging; Deloxide's
logging-and-visualization feature is not compiled. The external chaos suite runs well below this
workload's throughput. Its measured diagnostic-image run and recovery times were within a few
percent of the release image's, which qualifies the chaos scenarios and their evidence, not the
diagnostic image's production throughput. An engineer comparing a different workload records the
ordinary baseline, active-only mode, order mode with checking enabled and disabled, and stress
mode separately on the same host.

**Scheduling stress.** A `deloxide-stress` build compiles Deloxide's random preemption into its
tracked locks. A thread that already holds a tracked lock and asks for another sleeps first with a
fixed probability, for a delay drawn between two bounds, and a configuration may also yield a thread
after every release.
An active cycle needs two threads that each hold what the other wants at the same moment; widening
the window between one nested acquisition and the next makes the lifecycle paths that take nested
locks meet that moment far more often than an idle schedule does. Disturbance never decides a
finding: the detector reports the same cycles it would report without it.

`StressConfiguration` is the typed configuration, recorded with the selection in every process's
evidence. It is bounded by construction: a probability in millionths of at most one, delays of whole
microseconds between 1µs and 2ms, the shortest no longer than the longest. The lane's configuration,
`StressConfiguration::LANE`, preempts one in twenty nested acquisitions for 20µs to 200µs and does
not yield after releases. The longest delay holds one runtime worker for a small fraction of the
shortest physical product deadline, and the product's deadlines are not widened for it. A first
configuration, a quarter of nested acquisitions for 50µs to 1ms with a yield after every release,
made the stressed nodes miss their startup and request deadlines; so did one in twenty without the
yield while four scenarios shared one process, which a plain diagnostic build of the same scenarios
met. The cost is not the delays alone: a stress build enters Deloxide's process-wide detector twice
on every mutex and write acquisition, once to decide the delay and once to acquire, so every node of
every scenario in one process contends on that detector. The stressed scenarios therefore run one
at a time. Deloxide
draws its preemptions and delays from entropy it seeds itself, so a configuration reproduces the
distribution of the disturbance, not one schedule; a replay repeats the workload and the
configuration.

Deloxide applies the disturbance only inside its blocking acquisitions, and its stress build
disables its own optimistic mutex and writer fast paths. The tracked adapters therefore skip their
own immediate try in this build and enter Deloxide's blocking acquisition directly, registering the
waiting site first. Deloxide keeps its reader fast path, so a shared acquisition that finds no writer
is not delayed. Because every mutex and write acquisition then reaches Deloxide's global detector,
its held set is populated as in an order build, and the adapters keep the caller's live guards so a
self wait is still reported. Deloxide's component-based strategy is not offered: it appends every
nested acquisition to a list it never trims and scans that list on each one, so its memory and its
cost per acquisition grow with the life of the process. The random strategy keeps one preemption
counter per lock it delayed, which grows with the locks a process constructs and is bounded by the
process's life within its invocation bound.

The stress selections run every active-only probe, conformance check and owner test again, and
between them every scenario of the active-only selection but the report tool's triage, which drives
no lifecycle path. `deloxide-stress` runs the lifecycle scenarios tagged `@deloxide_stress` and the
paced-driver scenarios with the stressed Rust driver; `deloxide-stress-restore` compiles the same
build under its own name and runs its probes and the capture, restore and checkpoint-transfer
scenarios tagged `@deloxide_stress_restore`, in a lane of its own because the stressed scenarios of
both, one at a time, would take most of one lane's budget. The `probe.stress-disturbance` probe proves the
disturbance is applied in each: twenty thousand nested acquisitions must wait at least the shortest
delay for half the preemptions the configuration expects, and record the lane's configuration. Its first run found that the adapters'
immediate try bypassed the disturbance entirely, and that a self wait went unreported once
Deloxide's held set was populated; both are fixed in the adapters, and the probe and the stress
selection's self-wait probes are their regressions.

**The tracked surface.** Every `sync::blocking` mutex, read-write lock and condition variable is an
adapter over Deloxide. The adapters retain `new`, `lock`, `try_lock`, `read`, `write`, `try_read`,
`try_write`, `get_mut`, `into_inner`, `Default`, `From` and guard dereferencing. Locks are not
poisoned; `Debug` tries the lock and never waits. Timed, upgradable, mapped, fair and reentrant
acquisitions are unavailable because this backend cannot track their contract. Constructors and
successful guards retain caller locations; an acquisition that waits separately registers its
waiting site and requested access. The compiler synchronization gate classifies these as the
acquisitions they wrap.

A condition variable keeps the Shuttle adapter's `wait` and `notify_all` interface and an exact
count of the waiters in each notification generation. Waiting removes the caller guard's held
lease while the lock is released, and reinstalls it on reacquisition. Its internal state guard's
lease also leaves while the vendor condition variable releases that lock. A notified waiter
reacquires the caller's lock through its tracked adapter, so it can participate in an active cycle.

**Installation and active findings.** The process installs once, after its signal registration and
before any tracked lock or runtime worker, through `nervix-deadlock::DiagnosticRun`. The server's
`main`, the diagnostic scenario binary and the Rust paced driver own that placement. A tracked constructor before
installation panics with a configuration error; a second installation fails. Installation keeps
the vendor banner off standard output by temporarily redirecting that descriptor to `/dev/null`.

A `WaitForGraph` finding describes threads currently waiting in a cycle. A self wait is also an
active cycle: the mutex adapter checks a failed acquisition against its calling thread's actual
live exclusive guard in an order-instrumented or stressed build and sends that one-thread cycle
through the same bounded handoff. This establishes a real incompatible owner/wait pair; it does not infer an
active cycle from historical order. Deloxide 1.1.0's common-held-lock filter otherwise discards this
case once instrumentation or stress populates its held set. Recursive mutex acquisition and an
upgrade from one's own read guard remain disposable-process regressions in every selection.

**Historical order and source evidence.** A `LockOrderViolation` is a `PotentialCycle`, never an
active outage. For example, a thread can successfully take A then B, release both, and successfully
take B then A. The run retains the potential cycle and continues the workload. The pinned upstream
graph adds requested mutex and write acquisitions; it does not add requested read edges. Opposite
read-only orders complete without an order finding. A read guard held before a requested mutex or
write still contributes a historical edge, with its shared mode and multiplicity retained. This
limit also excludes some dangerous mixed orders: absence of a finding is not coverage of every
reader/writer combination.

The boundary retains directed edges between run-local lock instances, not between construction
lines. Each edge carries construction sites, `Live`, `Ended` or `Unrecorded` lock lifetime at
correlation, and source witnesses with run-local thread identity, optional name, held and requested
sites and modes, attempt count, and the number of identical live guards at the held site. Thread
names and construction sites copied into history survive registry removal. Lifetime observations
are not an atomic snapshot of all locks. Missing context is explicit. Source attempts include
unsuccessful nonblocking calls; only upstream successful acquisitions decide that a historical
cycle exists. Attempts are not claimed as successful-acquisition counts.

A complete cycle has no repeated closing node and rotates to its smallest lock identity. Witness
sets sort by source context and reject duplicates. Deduplication keys on the directed instance
cycle within one process, merges distinct source/mode witnesses, takes the maximum cumulative
attempt count for each context, and counts delivered callbacks separately. It preserves direction,
lock instances, known construction, ended lifetimes and guard multiplicity. New source or lifetime
context invalidates an existing review. It never equates instances merely because a constructor
line was reused.

**Bounds and handoff.** The live registry owns the live lock, waiting attempt and thread records;
none of its shard guards cross a tracked acquisition. Order instrumentation adds a run-bounded
history of at most 65,536 directed instance edges, 1,024 source witnesses per edge, and 64 guard
leases per thread. Ending a lock does not reclaim the historical edge budget, so a lock that lives
for one request and is taken under the lock of an owner that outlives it spends one edge per
request: relay admission records under their peer owner leave more than 13,000 such edges in the
three-node 40-relay materialized restore with a leadership handoff, and more when its relay
deliveries retry. A process regression keeps 32,768 per-request edges under one owner within the
history, and the edge-limit regression takes one more per-request lock than it keeps. Refused
history or count overflow becomes an explicit overload finding. The witness budget retains distinct storage
worker identities across checkpoint staging. Its process regression retains all 512 worker
contexts in one historical edge; a separate 1,025-context workload must record order-history
overload and fail qualification. The independent edge and held-guard limits remain fatal too.

The vendor dispatcher has an unbounded channel and swallows callback panics. The boundary callback
therefore only retains bounded identity vectors, submits to its lock-free `ReportHandoff` of 64
reports, counts refusals, and unparks the findings thread. Each queued active report retains at
most 64 threads/waits; an order report retains at most 65 identities to describe a 64-edge prefix.
The findings thread correlates source context and calls the emitter serially. Missing order payloads
are loss, not a clean run. Emitter panic aborts. Installation failure closes the handoff. A lost
history record unparks the findings thread when the loss count leaves zero, so history overload that
produced no upstream cycle reaches the emitter at once. The findings thread has no periodic wake: a
report, a loss or the handoff's closing unparks it.

The history, handoff, output and artifact limits are Nervix retention limits. They do not bound the
vendor graph, its cache, its pre-callback allocation or its dispatcher backlog. No exact upstream
flush barrier is available: evidence is an observation at the time it is read, and a process can
end with upstream callbacks pending. Deloxide 07 owns dependency and upstream graph/dispatcher
hardening; full diagnostic workloads retain the actual observed bounds and gaps.

**Recording and exit policy.** `--deadlock-evidence-directory` (`NERVIX_DEADLOCK_EVIDENCE_DIRECTORY`) selects an existing
local directory; without it the run uses standard error. The run first records empty evidence and
atomically replaces its own file after each finding. The current header is `NVXDLEVD`, evidence
kind 1, format version 3; unsupported versions fail clearly. The artifact holds at most 16 records,
with one slot reserved for retention loss after at most 15 distinct potential cycles. Each cycle
retains at most 64 edges and each text at most 512 UTF-8 bytes, remembering truncation. An artifact
is at most 128 MiB. Descriptions have a 128 MiB per-process budget; repetitions with unchanged source
context update the artifact without repeating the description. Changed context stays visible.
Exceeding a bound retains loss and cannot qualify.

An active cycle ends the process with status `3` after recording. Potential order continues with
unreviewed evidence. Handoff/history/retention overload, failed recording or output, or a recording
operation exceeding its ten-second budget ends with status `4`. The deadline is cancelled after a
successful potential recording; no detached deadline later kills a continuing workload. On expiry
it exits directly: a diagnostic write to a blocked descriptor must not delay the deadline itself.
Exit bypasses handlers, as for a [forced exit](./shutdown.md#exit-status). Ordinary logging,
visualization and browser startup are unnecessary. Nothing uploads evidence, logs protected values,
or uses source/lock identities as metric labels.

**Local inspection and triage.** The ordinary `nervix-deadlock-report` tool needs no detector or
running node. Select and export complete current values, inspect the original indexes, and write a
reviewed copy of the original process evidence:

```bash
just deadlock-report inspect /var/tmp/nervix-deadlocks/deadlock-PID-TIME.rkyv --source potential --export /var/tmp/potential.rkyv
just deadlock-report triage /var/tmp/nervix-deadlocks/deadlock-PID-TIME.rkyv --finding 0 --basis non-overlap --reason 'The owning operation serializes both paths before either lock is acquired.' --regression 'owner::tests::serialized_operations; retained run artifact' --output /var/tmp/reviewed.rkyv
just deadlock-report qualify /var/tmp/reviewed.rkyv
```

The placeholder artifact and regression names must be replaced with the observed run and a real
retained regression. Review uses `correction`, `non-overlap`, `shared-readers` or `lifecycle` and
requires a nonempty, untruncated reason and regression reference. A reader proof checks every
recorded mode is shared; other proofs are explicit engineering assertions, not machine verification
of a referenced test. A correction cites the fixed owner and the subsequent regression run. A
non-overlap proof names the enforced serialization; a lifecycle proof establishes disjoint
instance/operation lifetimes. A source line alone proves none of them. Triage keeps the complete
original cycle. Missing/truncated context or active findings cannot receive a potential proof.

Qualification of whole-process evidence fails on any active, lost, incomplete or unreviewed
finding. A selected export retains its selection scope and cannot qualify its source process,
even when the filter yielded no findings. Loss always remains visible through a selection. The
`qualify` command exits `5` for nonqualifying evidence and `4` for an invalid artifact or operation.
It qualifies recorded evidence; the engineer also verifies workload completion and successful
checks, the run selection, pending-callback limit, revision and declared coverage. Keep reviewed
copies separate from files a live recorder replaces. The operator's workload is not ended merely
because an unreviewed historical cycle exists.

**The diagnostic lane.** `just test-deloxide`, `just test-deloxide-order`,
`just test-deloxide-stress` and `just test-deloxide-stress-restore` run the lane of each selection,
and CI's `deloxide` job runs all four side by side for a pull request labeled `deloxide`. A change
the Deloxide rule applies to runs them locally, and the label stays off by default, as
[CI labels](./developing-nervix.md#ci-labels) says. A selection is named after the diagnostic
build feature it compiles, or extends that name and declares the feature when it runs workloads of
the same build in a lane, budget and CI runner of their own; a
build records one diagnostic selection in its evidence whichever selection runs it. An invocation
runs in every selection unless the inventory names the selections that run it. Each selection runs
the Postgres and MongoDB pool wait scenarios in a dedicated invocation. Two emitters share one
connection. The queued emitter's status shows the wait, and its metrics record how long it lasted.
The MongoDB scenarios reach the blocking dispatch's tracked queued-work lock in
`crates/execution/src/blocking.rs` when the node constructs the shared client's native driver as an
ordinary blocking call. The pool registry, driver checkouts and database locks are outside the
detector's tracked surface.

The stress selection runs every probe, conformance check and owner test of the active-only
selection, its `stress-scenarios` invocation of the one- and three-node lifecycle scenarios tagged
`@deloxide_stress`, which drive client contract transactions and their rejected rollbacks, the
drain of buffered branches before an alteration, interleaved branches with remote acknowledgement
owners, a lost acknowledgement and a producer restart, session restarts that resume a producer and
consumer, a domain restart that replaces its consumer, a memory-pressure pause of scheduled
ingestors, an Iceberg commit that waits for Data or the Emitting Extra, a Roto function's
column builder, TLS rebinding of every HTTPS listener, batched inference over interleaved branches,
a restarted voter's ownership, and graceful shutdown with a slow cordon release and diagnostic
server processes that stop gracefully, and its
`stress-paced-simulation` invocation of the paced-driver scenarios with the stressed Rust driver.
The Python companion uses the ordinary `nervix_client` package installed with the prerequisites.
The runner selects that prepared interpreter explicitly, independently of its diagnostic Cargo
target directory. The detector observes the diagnostic nodes those scenarios drive; it does not
track synchronization inside the Python host or its ordinary client package.
Endpoint ACK lifecycle examples carry `@deloxide_stress_endpoint_ack` and run in the separate
`stress-endpoint-acknowledgement` invocation. Its serial process has a 900-second bound, including
the existing 360-second teardown reserve. The baseline lifecycle process has a 3,960-second bound,
and every invocation shares the selection's 14,400-second workload budget, which starts after its
separate 4,800-second build budget. The
inventory checks require the baseline and endpoint groups to be disjoint and account for every
registered example; this partition changes no product deadline or ordinary scenario concurrency.
The six transaction-retention examples carry `@deloxide_stress_transaction_retention` in the
separate serial `stress-transaction-retention` invocation, with the same 900-second process bound
and 360-second teardown reserve. This phase runs before the baseline lifecycle process and shares
the selection workload budget. Inventory checks cover all three disjoint lifecycle groups and
their complete correspondence with the active-only workloads.
The restore selection runs the build's probes and its `stress-restore-scenarios` invocation of the
scenarios tagged `@deloxide_stress_restore`: backup capture and restore of WASM branches, Kafka
offsets, deduplicator keys and windows, materialized relays and native metadata, complete restore
generations, staging quota and reclamation, delayed restore coordinators, bounded multi-domain
backup waits and their recovery, and the drain of a large-state WASM owner through bulk checkpoint
streams. Its serial scenario process has a 4,320-second bound, including a 360-second teardown
reserve, so its 84 registered examples have a 3,960-second suite budget. Check 41311131846
completed 78 examples at the former 3,840-second suite limit, including both added NATS STREAM
lost-PubAck examples in 30.6 seconds; the final window example had passed its body and one was
still queued. The revised bound allocates time for those examples while preserving a fixed limit and
the same teardown reserve. Every stressed scenario runs one at a time under its own `stress.`
identity, with the scenario, examples and invariant of its active-only counterpart and the owners
that counterpart reaches.
`tests/deloxide-inventory.toml` is the lane's bounded inventory. It registers every workload a
selection runs, each with a stable identity, the invariant it owns, the selections that must run it
and the coverage it declares: the disposable-process probes of `nervix-deadlock`, the tracked
locks' conformance checks of `nervix-primitives`, the diagnostic owner tests of the server library,
and the tagged scenarios with the number of example runs each must make. The three
`@remote_ack_owners` scenarios add four example runs across interleaved branches, a lost
acknowledgement and producer restart; every selection exercises the tracked correlation and peer
admission owner locks. The `@shutdown_kafka_handoff` scenario runs in every selection and reaches
the ingestor quiesce control's tracked locks while a stopping node closes intake, waits for its
attached emitter's handoff, and finishes admitted Kafka acknowledgements. The async gate wait,
remote delivery and scheduling order remain outside the detector's observation and have the
Cucumber and chaos checks in [Shutdown And Recovery](./shutdown.md). The
`@shutdown_leader_change` scenario also runs in every selection and reaches the tracked entity-gate
state while a stopping follower repeats the remaining handoff through a new leader. Its leadership
observation, transport waits and shutdown timeout remain outside the detector's observation.
The `@shutdown_terminating_destination` and `@shutdown_unactivated_handoff` scenarios run in every
selection too. The first reaches the tracked entity-gate state while a stopping leader engages and
releases the gates of moves that a terminating peer refuses to prepare; the second reaches it while
a node's runtime teardown ends the lease a failed activation left held and waits for the lease's
task. Their gossip hold, activation pause and transport waits remain outside the detector's
observation. All four scenarios carry `@deloxide_stress`, with separate stress workload
registrations that reach their owners under bounded scheduling disturbance. The inventory also bounds the lane: separate
real-time budgets for a selection's diagnostic builds and workloads after its prerequisites, a bound
for every invocation, a stop
grace period, the reserve the scenario binary keeps for its own teardown inside its invocation's
bound, and how many scenarios run at once, which is the same on every machine.

The fault harness shares its observation and release barriers through
`src/fault_injection/pause.rs`. The barrier owns watch-backed reached, released and delivered
state and the one-shot atomic claim; fault selection remains in the harness's owning modules.
These async observations introduce no tracked blocking-lock owner. Deloxide continues to measure
the registered product locks, while the public scenarios and model checks exercise pause ordering
at their applicable boundaries.

The host suites' declared action channel arms subscription-opening or clock-attachment refusals on
every node and confirms their application before a suite restores its session relay. Each
testing-only map is keyed by node and consumes its entry once at the cold opening boundary,
releasing its guard before sending the refusal. The respective teardown action removes unused
entries before another test can open a subscription or attach a clock.
The map operations and the host's pipe waits are untracked; they add no blocking-lock owner or
product synchronization protocol. The action owner's ordered-confirmation and deadline checks,
the Python pipe-adapter checks and the one- and three-node `client_suites.feature` rows hold this
harness exchange to its contract. Deloxide does not observe the host processes.

The `@restore_client_inspection` one- and three-node examples fill the real filesystem execution
class before an accepted restore applies its client configuration, then release capacity and require
every restore step and the configured client to survive. Their active, order and restore-stress
registrations reach the class-local FIFO admission and drain fence in `crates/execution/src/workers.rs`.
That owner record names both workload identities. The asynchronous memory and queue-capacity waits,
inspection observation and parked test workers remain outside the detector; the owner unit tests
and public scenarios retain their admission, cancellation and completion assertions.

The `@client_wire_standalone_preparation` scenario holds a coordinator after its standalone
transaction lookup and after preflight, while two leadership transfers let another coordinator
apply the same command and engage its domain pause. Its active, order-analysis and stressed
registrations reach the transaction impact recorder's tracked locks. The lookup, preflight and
resume barriers use the existing async pause owner, whose ordering remains outside Deloxide's
observation; the public outcome and dependent mutation assert recovery under the original
execution reference.

The `@client_wire_standalone_completion` one- and three-node examples hold a coordinator after a
failed commit attempt until transaction reconciliation commits the same command. The testing
hook reads its node/domain point in `FaultInjectionState::command_pauses` once per failed attempt,
clones the watch-backed pause and ends the map guard before waiting. The resumed coordinator
removes the one-shot point after release. Both this DashMap and the watch wait are untracked by
Deloxide. The owner test and
public examples assert the original response and exact replay without changing commit ordering.

The `@explicit_commit_recovery` one- and three-node examples hold an explicit `COMMIT` after a
failed execution releases its transaction lock, until another coordinator records the outcome.
Its testing hook reads the exact node/transaction point once per failed attempt and uses the same
watch-backed pause owner, ending the map guard before waiting and removing the one-shot point
after release. That map and async wait are outside Deloxide's observation. Owner tests assert
recorded success and failure, including diagnostics, and `OutcomeUnknown(StillApplying)` for an
unfinished commit; the public examples inspect the original transaction identity and applied operation.

The registered `@pulsar_message_metadata` workloads cover ingestor metadata in all three delivery
modes, branch-local event-time windows, broker redelivery and independent broker-stored batches.
The batch oracle checks member sequence and event-time precedence, envelope inheritance and exact
member positions. Its bounded protocol publisher and the driver's synchronous batch expansion add
no tracked lock. The ingestor's checked metadata and
single pending read failure are instance-owned. Cancellation returns any gathered prefix without
consuming the pending failure. Borrowed visitors add no synchronization or concurrent map. Deloxide
observes the existing host state; foreign Pulsar driver channels, borrowed visitors and asynchronous
broker waits remain outside its tracked lock graph. The existing ingestor-host Shuttle checks
retain responsibility for host acknowledgement and cancellation interleavings.

The registered `@restarted_voter_observation` workload reaches whole-cluster restart and automatic scheduling when the leader first hears a voter through a relayed heartbeat. Its test-only watch channels and concurrent fault map are untracked. The registered native metadata restore workload exercises distributed Kafka checkpoint replication, acknowledgement, restart and exact restoration above the resident replication message budget; its stream waits and assignment atomics retain their complementary checks.

The `@restarted_voter_observation` workload also reaches concurrent live-policy discovery. Its
test-only reconciliation gate releases after leadership is established and remains outside the
detector's tracked lock graph.

The `parameters.multi-span-duration` workload belongs to the existing `cluster-parameters`
invocation in every selection. It observes committed and running policy through the existing
installation and status owners. Plexus duration parsing adds no tracked synchronization; its
grammar and canonical round-trip checks own literal correctness.

The lane builds all selected executables and diagnostic drivers before starting its workload clock.
For each prepared invocation it lists what the build holds or reads
the tagged scenarios from the feature files, and refuses a registered workload that the build no
longer holds or holds ignored, a discovered probe, conformance check, owner test or tagged scenario
that is not registered, a scenario whose example runs changed, and an invocation that selects
nothing. It reports how many workloads it discovered, selected, executed and saw complete. Global
detector configurations never share a process: each probe workload is a disposable child, each
conformance check and each owner test installs its detector in a fresh process, and each scenario
binary process installs once in `main`. Active detection runs its tagged scenarios together, and
the one input it passes the scenario binary selects every feature file of the invocation: the
inventory names several files of one invocation in one directory, and the lane passes them there as
one alternation, because the binary takes `--input` once. Order analysis starts a fresh process
per feature and gives the six large materialized restore and four
complete-generation restore examples their own processes. These restores each start several nodes
and carry large state payloads, so per-example order histories stay within the detector and host
budgets. Their `order_tags` in the inventory select and account for every example. Every diagnostic
server and paced driver process installs its own detector. Each selection compiles one diagnostic
build, `deloxide-stress-restore` the stress selection's under its own name, and the diagnostic
builds stay apart from ordinary, fuzz, Loom, Shuttle and Turmoil builds.

The conformance checks are the tracked adapters' own: which locks a diagnostic build selects, that
`Debug` formatting tries a lock and never waits for it, that a value moves in and out of a lock, the
exact count of waiters a notification wakes, the refusal of a second installation, the registry's
record of a thread across its exit, and a tracked wait that proceeds once its lock is released.
`nervix-primitives` sits below `nervix-deadlock`, which owns evidence files, so a conformance check
records none. Its detector's emitter panics on any finding and a panicking emitter aborts the process, so
the lane ends such a check as `signaled`, with the finding in its retained output.
`just test-primitives-deloxide` runs the same checks in one process for each selection, beside the
other modes' conformance.

Stress widens timing windows; it does not make untracked waits visible. A Tokio mutex, channel or
`Notify` wait, a DashMap shard, dependency locks, an atomic publication and a wait on another node
are invisible to the detector with or without disturbance, and a workload that stalls on one of them
ends as `timed-out`, not as an active cycle. Those owners keep their Shuttle, Loom, Turmoil and
Chaos evidence. A dependency's own channels are invisible in the same way: closing a database waits
for the storage engine's background workers through the engine's worker channel and active-worker
count, with no tracked lock involved, so that close is held by the pinned engine's own worker-stop
tests and the store-close regression beside `ApplicationStartup::close_stores`, not by the lane. A
stressed workload that fails is reproduced first as a focused failing test against its owner before
the owner changes.

Every process the lane starts runs in a session of its own. A process that outlives its bound
receives `SIGTERM` and, after the stop grace period, `SIGKILL` with its whole group. The lane is a
child subreaper, so a process that left its group is found too, and anything still running after an
invocation ends is killed and fails the lane. The lane names each ending:

| Ending | Lane class | Lane status |
| --- | --- | --- |
| A process reported an active cycle, or a failed invocation's evidence records one | `active-deadlock` | `3` |
| Recording or output failed, findings or context were lost, or the recording budget expired | `diagnostic-failure` | `4` |
| A process outlived its bound, or the lane's budget expired | `timed-out`, `budget-expired` | `124` |
| A signal ended a process | `signaled` | `1` |
| A test or step failed | `failed` | `1` |
| A process was left running | `leftover-processes` | `1` |
| A registered workload did not run or ran ignored, or the scenario count differs | `incomplete` | `1` |
| Evidence is missing, partly written or does not qualify | `evidence-missing`, `evidence-partial`, `evidence-unqualified` | `1` |
| The inventory, a build or a prerequisite is wrong | `inventory`, `build-failed`, `prerequisite-missing` | `1` |

A failed invocation's evidence is qualified before the lane reports it, so a node that deadlocked
inside a scenario is reported as the active cycle it recorded rather than as the step it failed.
After each invocation that records evidence, every process observation must be present, completely
written and qualify. `nervix-deadlock-report qualify` prints one `evidence summary:` line of counts
per file, and the lane reports repeated deliveries of a retained potential cycle apart from findings
lost to overload. The first failure ends the lane.

A potential cycle fails the lane. The lane qualifies only the current run's whole-process evidence,
and it keeps no ledger that approves a recurring cycle: lock identities are run-local, and a source
line never stands in for a lock instance. A correction removes the order from the exercised
workload, and the lane is its regression. A reviewed infeasibility proof qualifies the retained
evidence of the run it reviews, for the owner's investigation and record; it never qualifies a
later run.

Each run keeps a fresh attempt directory below `<build target>/test-deloxide/<selection>/`, which no
later run reuses or removes: every log, the probes' artifacts, every process's evidence, the
description of every finding with its source sites, and `lane.json`. The record holds the revision
and whether the tree was modified, the toolchain, Cargo and Deloxide's locked version and source, the
inventory's digest, the selection, the features of every build and the bounds, and for every launch
its exact command, working directory, environment additions, bound, ending, duration, discovery and
accounting, with the qualification of every evidence file. All selected test executables and
diagnostic drivers build in a bounded stage before the workload stage starts its own clock. Each
stage records its budget, start, verdict and duration; a failed build starts no workload. A
`just build-deloxide-lane <selection>` measurement records `built` and cannot qualify as a completed
lane. `just test-deloxide-replay <lane.json>
<launch>` runs one recorded launch again, exactly, in a fresh attempt. OS schedules and stress timing
are not recorded, so a replay can take another interleaving; deterministic reproduction belongs to
Shuttle and Loom.

`just test-deloxide-qualification` proves the supervision on the probe binary's real processes,
through the lane's own launch, evidence and classification code. A two-thread deadlock, an evidence
directory that cannot be written, an untracked wait that never ends, an aborted process and, in the
order selection, an unreviewed serial inversion and retention overload must each fail the lane with
its own class and status, keep their output and the evidence they could write, and leave no process
behind. A consistent-order control must pass, and the recorded deadlock must replay to the same
class.

Under `just coverage-native-extras test-deloxide`, `test-deloxide-order`, `test-deloxide-stress` or
`test-deloxide-stress-restore`, the lane builds in the collector's instrumented target of the
feature its selection compiles, with instrumentation on workspace crates only, so dependencies such
as wasmtime's compiler keep the speed the product's deadlines assume. It takes the report tool, CLI
and shared client binding from the target its prerequisites built, starts every test executable
through Cargo's configured runner, and measures initial and warm passes of every selected build
under the same build budget and compiler context before any workload starts. It hands `lane.json`
to the collector, which exports nothing
unless the lane completed. CI's
`deloxide` job runs each selection this way, then the qualification, and uploads the completion
records, the diagnostic LCOV reports and every attempt directory whatever the verdict. Diagnostic
coverage stays out of ordinary coverage and its CRAP report. For a pull request labeled
`deloxide`, Check's `coverage-full` job requires each selection's complete collection with its
complete `lane.json`, and adds their lines to the
[full workspace union](./coverage-reports.md#the-full-workspace-union). The [Integration Test
Lifecycle](./integration-test-lifecycle.md#diagnostic-lane) chapter owns the job's bounds and
reserves.

**Applicability.** `[[owner]]` records in the same inventory cover every source file in which the
compiler finds a tracked blocking acquisition in a diagnostic configuration. Each names the
registered workloads whose processes reach its tracked locks, the path the lane does not reach and
why, or both. `just validate-deloxide-applicability`, part of `just validate` and CI's `checks`
job, reads the acquisition catalog `just ratchet` writes and fails on an owner without a record and
on a record whose file no longer acquires a tracked lock. The lane validates its inventory, then
delegates the comparison to `nervix-ratchet applicability`, which consumes the shared Rust
`MatrixReport` and finding types; Python never decodes the compiler catalog. It reports how many owners registered
workloads reach and how many record a path the lane does not reach. The catalog is the compiler's
resolution of the Deloxide adapters' operations, not a search for lock names. Every diagnostic
library and binary configuration that selects the server enables `testing`, as the lane's server
builds do, so acquisitions in testing-only fault controls require owner records too. This includes
the server's scheduling, drain and executor-occupancy controls and the consensus storage fault
controls. The `deloxide-connector-harness` configuration selects only the fake connector library and
the primitive boundary. Neither declares `testing`, and the lane's server builds compile that
dev-dependency without it as well, so the configuration compiles its owners as the registered
workloads do. Ordinary and modeled configurations retain their own feature selections. A record is a
reviewed declaration: the lane's coverage report is evidence about it, not a proof of ownership.
Format equality, malformed and out-of-bounds rejection, normalized-cycle deduplication and the
summary's counts are registered Bolero properties with the same assertion in ordinary and sanitizer
execution.

The command transaction retention workloads reach tracked consensus state and report ownership
while cleanup runs with an execution held before finalization. Ordinary and stressed cases cover
one- and three-node retention, followed by cleanup after finalization, and three-node leadership
recovery after the transaction's configured age. Their asynchronous barriers, proposals, leader
observations and transport waits remain outside Deloxide; the public outcomes and direct
state-machine regressions cover the retention decision. No synchronization protocol or memory
ordering changes at this boundary.

The MongoDB client-identity workloads prepare a private combined PEM and construct native TLS as
two ordinary blocking calls on one- and three-node clusters. Each call reaches the blocking
dispatch's tracked queued-work lock in `crates/execution/src/blocking.rs`, under which the queued
job is taken exactly once: by a blocking thread, or back by a caller that stops waiting. Active,
order-analysis and lifecycle-stress selections use the real mutual-TLS server, require an
identity-equipped client to write, and require its CA-only control to fail. Both callbacks run
after that lock is released; driver-internal locks, certificate I/O and network waits remain
outside Deloxide's observation. All four diagnostic lanes apply to these lifecycle jobs;
restore stress retains its existing selection. The jobs add no synchronization or memory-ordering
protocol of their own, so they add no Shuttle or Loom model.

The WASM reset publication workloads reach tracked transaction state and impact recording during
initial application and recovery on one- and three-node clusters. Ordinary, order-analysis and
stressed selections distinguish typed loss of publication leadership from a retained genuine
failure, preserve the reset's execution identity and generation, and check sibling branch state.
The genuine-failure control is armed before ordinary graph publications and observed pending until
reset preparation has been aborted, so another scheduling path cannot consume it. It remains
enabled until a known failed outcome is observed, then is cleared before exact replay verifies
retention independently of the injected condition.
The test fault maps, asynchronous entity gates and consensus/network waits are untracked;
the injected refusal establishes no claim about Raft election interleavings or memory ordering.

The WebSocket ingestor lifecycle workloads drop an ingestor, move its owner and recover from repeated
peer closes. Their ordinary and stressed selections reach tracked quiesce, schedule and teardown
locks. Socket I/O, close-handshake deadlines and reconnect timers remain outside Deloxide's
observation; public peer observations measure the delays, and a paused-clock host regression checks
that successful upgrades keep backoff until a delivered batch resets it. Direct connector tests
exercise suspension and close without claiming those socket waits are tracked locks.
The declaration-buffer workloads engage the tracked entity gate, admit text and binary frames
under BUFFER, and replay them after a codec change on one and three nodes. Their scenario and
stress records name the entity-gate and quiesce-buffer owners. Connection response headers are
published once and shared by messages and retained buffer entries; this adds no lock or mutable
map on the frame path. Upgrade-field installation has a focused external-iterator dispatch
contract; its local conversions remain analyzed. The registered `websocket-retained-metadata` Bolero property checks every
field and exact snapshot identity through the production retain/replay conversion. Client ping
timer and socket scheduling remain outside the detector and are exercised by real-peer owner tests.
The outbound connection owns its last written ping and one bounded catch-up response window in
ordinary mutable state. Cancelled reads retain that window, and only an inbound frame restores
ordinary activity tracking. This adds no shared synchronization protocol or tracked lock. The
production-owner cancellation and no-ping deadline regressions and the one-/three-node delayed
decoder-handoff scenarios cover the timer and real socket behavior; no model-checker or deadlock
claim is made for those network waits.

The WebSockets signaling handoff uses one bounded primitive mpsc channel only while signaling
accepts data and while its completed frames drain. A full queue backpressures signaling within its
TIMEOUT. The negotiating future owns the queue, and completion alone transfers it into ingestor
reads; cancellation or failure ends its exact lifetime. Suspension retains a completed queue and
drains it before reconnecting. Once drained, the ingestor drops the channel and steady socket reads
reach only task-owned state. This async-only queue protocol adds no tracked blocking-lock owner;
Deloxide does not establish its cancellation or capacity behavior. The three registered checks in
`crates/connectors/websockets/src/connection/ingestor/handshake/shuttle_tests.rs` exercise successful FIFO/header
handoff, a full queue racing expiry, and dropping negotiation before readiness through the
production owner. `just test-shuttle handshake` checks inventory, completed exploration and
nondeterminism; `just test-websockets-shuttle <full-check-name>` supports focused diagnosis with a
replayable failure schedule. One-/three-node public scenarios separately verify real-peer
handshake backpressure, ordered delivery and idle reconnection. Model checks claim no socket or
wall-clock coverage.

The native backup-wait workloads reach the client's pending-reply locks during multi-domain
capture, bounded wait expiry and recovery under the same execution reference. They run on one-
and three-node clusters, including expiry before the second cut, in the active and order
selections, with stress twins in the restore-stress selection, and name the
client request and exchange owners in the inventory. The detector observes their blocking
reply-registration and cancellation locks.
The first-domain lease-release recovery workload reaches those same client and storage lifetimes
after a consensus proposal is refused by an unconfirmed leader lease. Its active, order and
stressed-restore records require recovery under the original execution reference and a downloaded
archive with both quiesced domain cuts. The refusal owner's asynchronous mutex and the command's
retry waits remain outside the detector; the public scenario and typed response-boundary tests
establish their recovery and definitive-timeout outcomes without claiming an interleaving model.
The native foreign-command-reply and reply-kind workloads reach pending registration, mismatch
termination and session recovery on one and three nodes. Their active/order and stress records name
the client and exchange owners; Deloxide observes their blocking registry locks, while the
production-owner Shuttle checks cover registration racing the reader's termination.
Async command and reconnect mutexes, physical deadlines and network scheduling remain outside
its observation; the public scenarios and client-session regressions assert their wait, expiry,
leader-change and recovery outcomes directly. The bounded native-client case runs inside the
diagnostic harness and reaches expiry and recovery with tracked client locks. The CLI scenarios
exercise diagnostic nodes around ordinary subprocesses, whose own locks remain untracked.

The native restore codec rejection workload reaches the pending registry when a bounded gRPC peer
replaces a real completed restore's reply with a malformed or oversized message. Its four native
one-/three-node examples are registered for active, order, stress and restore-stress selections and name
the existing client and exchange owners. The stream captures its channel and generation together;
interruption uses the existing exchange lifetime owner and is fenced by that generation. A reply
from it cannot end a subsequently installed exchange. Ordinary owner tests hold
the reply across installation and require a real request on the replacement or a later session.
The detector observes pending-registry locking and generation cleanup, while the reply-reading
phase, async reconnect mutexes and transport buffering remain untracked. The ordinary CLI
examples separately verify status 3 and original-reference recovery.

The restore attempt-history workload reaches those same client lifecycle locks while recovering
from a lost completed answer, then observes a later local archive failure. Its two native
one-/three-node examples register active, order, stress and restore-stress selections through the
existing client and exchange owners. The client retains the original uncertainty and typed local
cause; restoring the exact archive allows recovery under that reference. File reads, asynchronous
transport and the ordinary CLI examples remain outside the detector's observation.

The native restore's final-frame handover races the ending of its attempt. The private
`RestoreHandover` owner uses one selected atomic: either the final frame obtains permission and
the ending retains uncertainty, or ending denies that frame permanently. The outgoing stream's
fused predicate prevents later bytes from completing an archive after an ending reported no
handover. This adds no wait or queue and retains the parallel feeder, eight-frame capacity and
256 KiB chunks. It publishes no payload and supplies no wakeup. The registered Shuttle check
`restore::shuttle_tests::shuttle_finishing_a_restore_attempt_fences_its_last_frame` drives the
production queued-frame predicate and fence with a 64-schedule DFS budget; ordinary real-gRPC
owner tests and native/CLI scenarios cover its integration. The check models no network and makes
no reference-count or cross-location memory-ordering claim.

The lane's state-store owner test starts its detector in a fresh process before constructing store
or executor locks and runs the current generation regressions: cancellation before and after pointer publication, snapshot
readers, queued checkpoint writers, corrupt and incomplete chunks, exact retry after reopen,
stale authority, bounded cleanup across 600 checkpoints and a 40 MiB guest save admitted with a
2 MiB reservation. Its evidence is retained beside the probe and scenario evidence. The lane
also exercises quota refusal and exact staging retry, partial chunks without receipts across
reopen, reclamation with applying and future generations retained, published and initial state
preservation, snapshot readers across deletion, and interrupted bounded reclamation resumed after
restart. Active-generation owner checks also exercise ordinary and same-revision inline writes,
replica installation, handoff, forced recovery, entity and stale-identity purge, queued writers,
exact publication retries, referenced-revision cursors and cancelled active deletion across restart.
Current-shape storage fixtures also qualify segmented replacement and incomplete unpublished
revisions in both initial and restored namespaces, with retained readers and reopen.
Retained readers keep complete deleted payloads; SST observations distinguish logical deletion
from snapshot release and explicit compaction. Header copies stay bounded, while Fjall's value
size queries and database caches retain their separate allocation owner. The node-local sweeper
takes the applied consensus read guard before the checkpoint
installation barrier, matching staging and publication; both remain held through bounded deletion.
The public quota scenarios retain active staging through completed sweeps and prove failed
targets remain gated after reclamation and restart on one and three nodes. The selected
scenarios run without retries in a binary built for the mode: in-process diagnostic nodes running
a workload, real diagnostic
server processes that stop gracefully with evidence that records a running detector and no
findings, each on one and three nodes, the buffered client alterations with overlapping holds and
failed drains or full-hold engagement, and the restore installation workloads. The latter exercise
the blocking applied-state authority guard through staging failure, complete publication, runtime
handle clearing and a delayed coordinator across leadership transfer and a successor's START.
The large-generation scenarios cover two 20 MiB saves and forty 1 MiB saves on one and three nodes,
failure after durable publication, cluster restart, branch isolation, saved ingestor offsets and
positive reclamation after resumed checkpoints and the state purge from module rebinding.
The three-node many-save case retains one replica per state and observes reclamation of both
owner and replica chunks.
The large branch-state scenario restores a 40 MiB deduplicator keyspace and a 40 MiB window beside
24 small branches on one node, through a failure after durable publication, a stopped restore and a
resumed one. Once the resumed domain runs, the window persists as a segmented checkpoint under the
installation barrier and reopens from it after a cluster restart. Its three-node example runs in
the ordinary suite only.
Restore workload setup sends durable mutations and activation through the Rust client, which
recovers the same execution reference when leadership moves; the raw subscription session keeps
its own row stream. Large-generation and staging archive captures use a two-minute command budget
so positive capture waits accommodate concurrent diagnostic workloads.
The three-node copy restore cordons its coordinator before planning, so every guest save uses the
remote chunk transfer straight into the receiver's state store.
Those restore scenarios also run in the ordinary public suite. The memory-pressure scenarios take
the node's pause lock as the pause collects every registered quiesce control and as each starting
ingestor reads the pause, on one and three nodes. The client consumer scenarios take the Rust
client consumer's state and parked-read locks in the scenario process as a consumer is restored
after a session restart and closed by a domain restart. The Roto scenario takes the bool column
builder's lock in every `push`, `push_null` and `finish` of an admitted function call, for a
selected, a dropped and an absent value. The TLS rebinding scenario replaces the HTTPS listener's
TLS configuration on every node as a TLS VHOST is created and rebound, while each connection the
background HTTPS posts open reads it. The batched inferencer scenario admits interleaved batches of
two branches through their relays and branch tasks. Each of the three runs on one and
three nodes. On three
nodes with a replica, the deduplicator, window and guest-save restore scenarios leave the owner's
lifecycle and branch checkpoint announcements with the replica's lifecycle handle, where the
replica task takes them under the same lock.

Every inferencer owns its native session exclusively in the branch task, with no lock.
Each admitted batch awaits executor jobs behind the data-path semaphore that the session moves into
and comes back from, even when the model refuses a message; a job that panics loses the session, and the branch
loads it again for its next batch. The previous tensor generation remains installed until all
successor state and public output tensors of a message validate; successor tensors move from ONNX
output handles into the next generation without Arrow decoding. Route timers dispatch the already
constructed results and never invoke the model. INITIALIZE records are prepared before publication and
shared immutably by new branches. No tracked lock or shared-map protocol is involved: Deloxide,
Shuttle, Loom and Turmoil do not observe the opaque native operator. The ordinary public scenarios
in `inferencer_state.feature` and `inferencer_admission.feature` exercise ordered, interleaved
branches on one and three nodes, different route cadences, filtered and refused inputs, and atomic
state preservation after a native failure.

The ONNX inspection admission scenario holds the leader's control permits, sees the inspection
behind CREATE INFERENCER wait for one, releases them and sees the same inferencer created on one
and three nodes. Its paired stress registration reaches the occupancy holders mutex under bounded
scheduling disturbance. It also observes the inspection's Commands charge returning to zero.
The `owner.onnx-metadata-inspection` workload runs production-wrapper queue recovery in the fresh
process the lane launches for that exact owner, then the bounded-read and cancellation regressions,
including retaining the buffer charge while a
cancelled read is still in progress. Metadata inspection keeps ONNX's operator concurrency at one;
sequential preparation of an explicit native image, loading, optimization and release run as one
job behind the control semaphore. The thirty-second bound includes memory admission. Phase events
and budget snapshots distinguish memory waiting, permit waiting, image reads, session initialization and
release. No shared cache, global lock or atomic protocol is added. Filesystem waits and native
synchronization remain outside the detector; the existing executor cancellation Loom models own
the flag's memory-ordering contract. The dependency's own locks and threads remain outside Deloxide; the isolated native owner
regression measures the live temporary session's process thread count, and the public branch-batch
scenario retains its exact interleaved-branch output oracle.

Shuttle checks the production handoff's delivery/refusal and close races, including counter drain,
through the registered replay-capable harness, in the Shuttle build where no detector is installed.
The queue internals and OS wakeups are opaque; the relaxed refusal counter publishes no other
location. `OnceLock` publishes the installation port; no new independent cross-location atomic
protocol is introduced. Existing primitive Loom conformance remains separate. The lane's supervisor
runs outside every diagnostic process: it adds no synchronization to a process it observes and
reads only the processes' exits and the evidence files they wrote. Deloxide models no async or network scheduling. Tokio locks,
channels, `Notify`, DashMap shards, dependency locks, atomic protocols, missing notifications and
cross-node waits remain outside its detection claims and retain Shuttle/Loom/Turmoil/Chaos checks.
No diagnostic check proves safety for an untracked path or an order the workload did not take.

**Diagnostic images under external chaos.** The lane runs diagnostic nodes in a scenario binary or
as local processes; the external chaos suite runs them as packaged containers under real process,
pause and network faults. The `diagnostic` target of `Dockerfile.al2023` builds the server of one
selection, `NERVIX_DIAGNOSTIC_SELECTION`, with the ordinary CLI and formatter and the
`nervix-deadlock-report` tool, on the release image's CPU runtime. It declares the selection in its
`io.nervix.diagnostic.selection` label, and every image, release or diagnostic, declares the revision
it was built from in `org.opencontainers.image.revision`. The release targets copy their binaries
from the builder's release artifacts and the diagnostic target from its diagnostic ones, so a build
of one kind cannot produce an image of the other, and the diagnostic image never enters a published
manifest. `just docker-build-diagnostic` builds it; CI's `build-diagnostic` job builds the
`deloxide-order` image beside the release images whenever a chaos suite runs, and the suites run
against both. The chaos runner reads the label: every node records its evidence in a directory of
the run, the run freezes the nodes once its Docker event recording is closed, and the image's own
report tool qualifies every file before cleanup. A run fails unless each node holds one complete,
qualifying evidence file of the declared selection for every process start the recording shows,
and no node ended with status `3` or `4`; an unreviewed potential cycle fails it as in the lane.
The suite refuses an image whose labels name another kind or revision than its caller asks for.
[External Cluster Chaos](./cluster-chaos.md#diagnostic-images) owns the runner's contract and
artifacts. The evidence observes each process up to its kill, pause, stop or the freeze, without an
upstream flush barrier, and only its tracked thread-blocking locks; recovery, ledger and timing
verdicts stay the scenarios' own, with the product's deadlines and the suite's budgets unchanged.

The evidence verdict and the scenario verdict are separate. A run can retain qualifying evidence
from every process and still fail its ledger, recovery checks or controller budget. A soak
qualification requires both suite verdicts to pass, with every configured entry complete on the
ordinary and diagnostic images of the same revision. The owning task records the revision, both
immutable image digests, every shard verdict and the diagnostic process-start and evidence-file
counts, together with failed attempts and their owning corrections. Per-process evidence qualifies
the tracked lock activity that was recorded; the complete scenario verdict also establishes the
delivery and recovery behavior that the external runner observes.

## Deterministic Concurrency Verification

The consensus failed-submission fixture retains one async-mutex-owned state: idle, armed for a
follower, or delivered with the complete request boundary. Each append stream retains its scoped
control, so submission reaches no concurrent registry. Only a nonempty request to the armed
follower consumes it, and later requests proceed. The unit control check and three-node public
regression qualify that fault and recovery; they make no memory-ordering or lock-free notification
claim. Deloxide does not observe the async mutex. The fixture adds no tracked acquisition and is
inert outside test builds.

The relay interaction's ordinary output-wake test stages a collected batch through the production
admission path and awaits its domain-owned collection deadline before making the output wake
ready. It requires the wake to win and the exact batch to remain deliverable afterwards. Its initial
pending poll uses an empty input, so establishing that state does not depend on finishing a poll
within a one-millisecond wall-clock interval. This checks arbitration against two ready events
without changing production timing or synchronization.

The Pulsar emitter uses the shared `ConfirmationWindow` and its registered property and Shuttle
checks for concurrent broker answers, timeout and enqueue failure. Under `NO ACK`, one emitter task
owns its retained send receipts and the first failed receipt; it collects completed receipts
while publishing and awaits the rest at finish under the host's deadline. No receipt or outcome
is persisted or published through a shared map. The driver and its asynchronous channels remain
outside Deloxide's tracked locks. The registered `scenario.pulsar-finish-at-stop` and
`stress.pulsar-finish-at-stop` workloads exercise that finish through one- and three-node STOP,
including the host's tracked quiesce and teardown paths.

The MQTT emitter's QoS 0 publishing has the same shape. One emitter task owns the flush notices of the
publishes its client took, the driver's one-shot completions that its event loop ends once it has
written and flushed each publish. The task drops the notices that ended at the start of each
publish and awaits the rest at finish under the host's deadline, in the order the client took them.
No notice or outcome is persisted or published through a shared map, and the driver's event loop and
its channels remain outside Deloxide's tracked locks. The registered `scenario.mqtt-finish-at-stop`
and `stress.mqtt-finish-at-stop` workloads exercise that finish through one- and three-node STOP,
including the host's tracked quiesce and teardown paths.

An MQTT ingestor connection has one event-loop owner. The ingestor places a numbered request
on a connection-local watch channel before waiting for one publish. The driver passes that interest
to the MQTT event loop and accepts at most one reply for the request. The ingestor advances the
number only after receiving the reply. Dropping the wait withdraws interest without advancing the
number, so a racing reply stays available to the next read and the driver cannot decode another
publish for the same request. The only retained reply belongs to that read, in progress or just
cancelled. It holds independently owned admitted bytes or a compact discard acknowledgement.

The event loop's interest wake-up occurs before it applies a packet or starts writing a response.
The driver still sends pings and acknowledgement requests and observes broker packets up to the
next waiting publish. It publishes the written acknowledgement count, whether a publish is waiting
ahead of a pending subscription answer and whether the connection ended. Acknowledgement waits
finish on their target count, connection failure or the negotiated write deadline. None waits for
the next host read. The channels and watches use asynchronous operations outside Deloxide's tracked
locks. The Shuttle checks below and real broker scenarios cover the handoff and keep-alive.

One connection-owned discard state retains its prepared
acknowledgement until queued, its shared confirmation target until written, and its original
physical deadline across cancellation. Gathering ends at a discard without starting its ACK:
the host acknowledges the ordinary prefix first, and the following read starts the discard's
physical deadline, preserving MQTT receive order. Queue admission advances the connection's
request count and retained state in the same poll; confirmation returns its size outcome once. The
ordinary paused-clock test checks the retained deadline; the production-owner Shuttle check
races cancellation with these transitions and the ordinary prefix's acknowledgement, requiring
one size notification, writes in packet order and the following ordinary publish.

The ordering contracts above are checked against the production owners under Shuttle. A check
runs several tasks or threads through one scheduler, which chooses an interleaving at visible
synchronization points. It can expose a lost notification, an early drain, a double completion, or
a stale generation without depending on which OS thread happened to run first. A deadlock is a
failed check. The model is the surrounding schedule and test data; the protocol under test is the
same type used by the data plane, not a copied implementation of it.

Shuttle does not model elapsed time. Under Shuttle the boundary's `time` family is Shuttle's: a
sleep yields once, and a timeout does not measure its deadline and fires only when a check triggers
it by task label through `nervix_primitives::time::trigger_timeouts`. `Instant::now` still reads the
operating system's monotonic clock, while paused-time controls do not advance a simulated clock.
Checks of deadline ordering therefore use an already-passed or far-future instant and explicitly
choose whether the timeout wins. Ordinary tests on a paused Tokio clock retain responsibility for
actual timer behavior. No concurrency check uses a wall-clock bound, sleep poll, or `recv_timeout`
to establish progress.

Only scheduler-visible operations create interleavings. In a Shuttle build the primitive
boundary selects every family from Shuttle or from its own adapters, as the [backend matrix](./execution-primitives.md#backend-matrix) shows, and
every package that owns the feature forwards it to the boundary, so the synchronization inside
vocabulary types such as `AtomicTimestamp`, inside dependencies such as the execution crate's
cancellation, and inside every connector is Shuttle's too, and so are the timers of every crate in
the graph. The feature changes the test execution environment, not the public protocol. Edge I/O,
sockets, filesystem access, and signals remain real and are outside a Shuttle schedule. A Shuttle
execution has no Tokio reactor, so a socket created inside a check panics and fails it rather than
reaching the network unobserved. A check's own records use unmodeled atomics on purpose, under the
[unmodeled permissions](./execution-primitives.md#unmodeled-primitives), so that recording an operation adds no scheduling point to it.

Some primitives are opaque to Shuttle: `arc-swap`, `concurrent-queue` and the `futures` crate's
atomic waker have no modeled implementation. The boundary runs each `ArcSwap` and `ArcSwapOption`
load and store, each `ArcSwap` compare-and-swap and read-copy-update, each operation of a lock-free
queue, each registration, wake and take of an atomic waker, and each read and write of a `OnceLock`
between two scheduling points, and calls the primitive directly in ordinary execution. Shared
ownership through `triomphe` or the standard library takes no scheduling point: a reference count is
real in every mode. The boundary's thread module supplies the scheduler-visible synchronous yield
that admission spin waits use. A check may claim an ordering around an opaque primitive only when
its relevant calls have visible scheduling points. Shuttle cannot interrupt an arbitrary instruction
inside it, and a check never claims the primitive's own memory safety.

A lost wakeup lives between a waiter's read of some state and its registration for the notification
a publisher sends after changing that state. Shuttle's own `Notify` keeps its waiter registration
behind a real lock and its `watch` channel reads its version without a scheduling point, so no
schedule could place a publication in that window, and a read followed by a registration looked safe
in a check even though a release between the two is lost in production. Its `broadcast` channel has
no implementation, so a check that reached a send on one panicked. The boundary's `Notify`, `watch`
and `broadcast` keep Tokio's semantics and take a scheduling point immediately before each
registration, each notification, each broadcast send and each read of the version that registers or
decides, and the atomic waker's adapter takes one before and after each registration and wake.
Tokio's `Notify` registers a future for `notify_waiters` when the future is created, and for
`notify_one` only when it is first polled or enabled; `notify_one` without a registered waiter
stores one permit; a waiter a single notification chose passes it on when it is dropped before it
observed it. A `watch` receiver marks the current version as seen when it subscribes, and a
`broadcast` receiver takes only the values sent after it subscribed. The conformance checks of
`crates/primitives/src/tests` run the same scripts against Tokio and against the adapters, and the
Shuttle checks there show that a publication between a read and the registration is reached: each
broken order deadlocks in some explored schedule and the correct one never does. The
ownership-handoff checks separately exercise release-before-wake and register-before-read on the
production freeze owner. Reversing the latter order deadlocks under both random and PCT schedules,
and the failing schedule replays.

Shuttle's own `broadcast` channel only type-checks: each of its operations panics. The boundary has
its own there too. It keeps Tokio's semantics, a receiver that fell behind and is told how many
values it missed included, and takes a scheduling point immediately before each send, each
subscription and each look for a value. A receiver hears only what is sent after it subscribed, so
an owner that reads some state and only then subscribes can miss a change announced in between. The
same conformance scripts run against Tokio's channel and against this one, and the Shuttle checks
beside them reach that window: the broken order deadlocks in some explored schedule and the correct
one never does.

Shuttle explores sequentially consistent schedules. It cannot prove that a chosen `Relaxed`,
`Acquire`, or `Release` ordering is sufficient on weak-memory hardware; a claim that depends on one
is a Loom model, described under [Memory-ordering models](#memory-ordering-models). Cucumber
remains the public behavior test: when a scheduling defect affects a Plexus operation, runtime
output, or process outcome, its Shuttle regression is paired with a scenario through that
interface. A scenario cannot exhaust the interleavings of an in-process protocol, and neither a
Shuttle check nor a Loom model can verify the whole cluster, socket, disk, or browser path.

### Check contract and runner

Each check names the invariant in its test name, drives competing operations on the production
owner, and asserts the state at meaningful transitions or after all participants have joined.
Use an explicit handshake or scheduler-visible yield to position a race. When both the decision
read and waiter registration are scheduler-visible, a missed notification leaves the waiter
pending and Shuttle reports the resulting deadlock. Name a bounded number of participants so the
search remains reviewable; use bounded depth-first search for small races and random plus
probabilistic concurrency testing (PCT) for larger ones.

Every check runs through the one Shuttle runner, `nervix_model_harness::shuttle`: 100 random and
100 PCT schedules of depth three, 1,000 of each with a depth-first search bounded at 1,000
schedules, or one scheduler with the check's own bounds. A model in which either of two threads
can spin until the other moves takes 1,000 random and 1,000 PCT schedules without the depth-first
search: that search ignores yields and tries the lowest-numbered runnable thread first, so it
lengthens such a spin by a step per schedule until a schedule exceeds the step limit, while a
random or PCT schedule leaves the spin. Every schedule may take 10,000 steps; one
that needs more fails its check, because a step cap is an exploration bound, not a product timeout.
A random or PCT search that ran fewer schedules than it declares fails too, and a search that
finishes prints a record naming what it explored. `SHUTTLE_REPORT_STEPS=1` reports the highest
observed step count when tuning a check.

The primitive boundary's own conformance and race checks run in `just test-primitives`, which
builds the boundary once per mode; its Shuttle checks explore their small models exhaustively with
depth-first search, and each deliberately broken order must deadlock in some schedule.

`crates/model-harness/shuttle-inventory.toml` registers every check of `nervix-execution`,
`nervix-interconnect`, `nervix-client-core`, `nervix-connector`, `nervix-connector-kafka`,
`nervix-connector-mqtt`, `nervix-connector-redis`, `nervix-connector-sqs`,
`nervix-connector-rabbitmq`, `nervix-connector-syslog`, `nervix-connector-websockets`,
`nervix-consensus`, `nervix-server` and `nervix-deadlock` by its test's full name.
`just test-shuttle` lists the library tests whose full names contain `shuttle_` in each registered
package, built with its `shuttle` feature, and a run over the whole inventory fails when a
registered check is missing or ignored, or when a discovered check is unregistered. Each selected
check runs twice, each time in its own process: under the exploration it declares, then under
Shuttle's uncontrolled-nondeterminism detector, which runs 100 random schedules twice each and
fails when the second run diverges. A run counts only when its test passed and the runner printed
its record, and the command reports how many checks it discovered, selected, executed and saw
complete. Checks run beside each other, one per CPU the runner may use, so a run lasts about as
long as its longest check rather than as long as every check added together. A check's own two
runs stay one after the other, because both persist a failing schedule in its one failure
directory. The runner starts checks in selection order, records each one in its evidence as it
starts, and prints a check's output, with how long each run took, once the check ends. Nothing in a
check depends on what runs beside it: every process explores its own model under its own
scheduler, and a check opens no socket and writes no fixed path.
`just test-shuttle <filter>` selects the checks whose full name contains the filter in
every package; a package with no match is fine, and a filter that selects nothing at all fails. The
recipe uses the repository's kache-backed build and prepares the server's test dependencies; `just
test` continues to run the ordinary suite. `just test-client-shuttle <check>` explores
the native client's matching checks and their nondeterminism check for focused diagnosis; like
`just test-websockets-shuttle`, it builds only its own package and is no inventory or completion
gate.
`just cargo-clippy-shuttle`, whose package checks also run in `just lint`, lints every Shuttle
build with warnings denied, including every inventory package in test mode, where its checks are
compiled, so a check that compiles with a warning fails validation.

A failed check leaves `target/shuttle-failures/<package>/<fully-qualified-test-name>/`: the schedule
Shuttle persisted for the failing execution, the run's output, and metadata naming the check, the
run, the revision, the toolchain, Shuttle's version and the replay command. `just
test-shuttle-replay <schedule>` replays exactly that check in a fresh process with the schedule,
which ends where its execution failed and so replays that failure. `just test-shuttle-replay-check`
proves the path end to end: it fails one check deliberately after its invariant held, requires one
persisted schedule, and requires it to reproduce the failure in a fresh process. CI's dedicated
`shuttle` job runs both, only for a pull request labeled `shuttle`, and uploads
the failure directory in a tar archive as the `shuttle-failures` artifact when a check fails;
fully qualified test names contain colons, which the artifact uploader rejects as paths. See the
command recipes in [Developing Nervix](./developing-nervix.md).

The host checks share the dev-only `nervix-connector-fake` harness. Its ingestor channel detects
a read abandoned before completion, and its scripted record emitter retains the complete
values of each attempt. The ingestor loop remains the owner under exploration; the emitter
checks drive the production retained-payload and acknowledgement owners. Moving a fixture
does not move a protocol into the harness or qualify a real transport. The fake uses the
selected primitive backend and preserves the existing check identities and replay path.

Its assertion logs are harness coordination: one shared log orders the observations of its
scripted connector callbacks with the test's reads. Recurring trait overrides carry narrow
`bounded` source contracts naming that log and one synchronous, caller-bounded observation
update. Every log guard ends before a callback awaits input, cancellation or a scripted gate.
These contracts retain the fixture's synchronization under compiler review; production
connector and host synchronization keeps its own protocol contracts.

Canonical Kafka start selection is ingestor initialization. The connector host's `reset` contract
marks that admission before recurring polls; normal acknowledgements use the retained originator
and `commit`. Each offered-body or pending-seed bulk admission resolves its native state and
layout before retaining charged bytes; streaming those chunks performs no concurrent-map lookup.
A one-unit ingestor keeps direct native persistence. Distributed initializers share the startup
mutex with ownership capture and the final offset writer, scoped to one ingestor unit, while
recorded-partition commits continue through the existing assignment fence. The start request has
its sixty-second deadline, and bulk bytes retain their existing size, memory and progress bounds.

## Protocols and their checks

The consensus log chunk owner releases its iterator allocation and Commands reservation in the
same transition that hands out its final entry. Its Shuttle check races that transition with
another reader's reservation and leaves the first consumer parked: the other reader and a small
ingestor control reservation must finish without another poll of the exhausted chunk. This is a
control-plane memory-lifetime check, with no memory-ordering claim. The real-storage owner tests
also check that a partially consumed chunk retains its charge, and the public WASM/Kafka restore
outline checks ingestor readiness and Commands-memory headroom after restoring onto a fresh cluster,
allowing the retirement reservations that live Kafka consumers retain.
The semaphore waits are asynchronous and outside Deloxide's tracked-lock detection; the diagnostic
restore workloads exercise the surrounding storage and restore lifecycle.

A domain stop's requests and endings are committed state, so the order in which their entries
apply decides how a stop ends. `shuttle_requests_whose_clauses_act_together_commit_exactly_one_ending`
in `crates/consensus/src/domain_stop_shuttle_tests.rs` applies, through the production command
apply, an operator's `ENFORCE AFTER` ending, the licensing stop's forced ending proposed by a stale
owner, a completed drain's ending, another operator's `CANCEL` withdrawal and a late `STOP` in every
order: exactly one ending commits, it resolves exactly the requests the stop held when it applied,
the licensing request is never withdrawn, and a withdrawal or a request that lands after the ending
changes nothing. The owner's choice between clauses that act together is a pure function its unit
tests cover; the per-node drain views and reports cross the network in the Turmoil stop case of
[Deterministic Interconnect Simulation](./interconnect-simulation.md#scenario-matrix).

A node's runtime installations and activations run under the runtime admission's one installation
turn. `RuntimeAdmission::begin_installation` waits for the turn as an owned guard, and
`InstallationTurn::run` hands the section to a task that keeps the guard until the section ends.
The caller only waits for that task, so a caller that goes away cuts nothing short: a request
handler the interconnect server drops, or a task shutdown ends. Once drain support has ended,
terminal teardown takes the turn through `finish_installations` and keeps it. Keeping it matters: a
caller can check the shutdown just before drain support ends and ask for the turn only after
teardown has taken it, and a turn given back would let that caller begin a section while the runtime
stops. The check found exactly that schedule while `finish_installations` still released the turn.

A stopping node's save keeps the turn through `save_ending_installations` instead, before it stops
any execution, and teardown then finds it kept. The work the save waits for can itself wait for an
installation, so the save drains without the turn, takes it only once everything rests, and then
looks without waiting: when it finds work in motion, or an application that ended meanwhile, it
gives the turn back and drains on ([Saving What The Node
Holds](shutdown.md#saving-what-the-node-holds)).
`shuttle_a_save_lets_installations_begin_until_its_node_rests_and_none_afterwards` in
`src/application/runtime_admission_shuttle_tests.rs` races the production save against an
installation that a record the node holds waits for, against another one that installs a domain with
a record of its own, and against a third that asks for the turn once the save told the domains to
stop. The save never keeps the first one waiting, stops no domain in which a record is still in
motion, leaves none running, and lets the third one never begin. A save that drains under the turn
is a deadlock, which Shuttle reports.

`shuttle_an_installation_whose_caller_goes_away_ends_before_the_next_turn_and_the_runtime_stop` in
`src/application/runtime_admission_shuttle_tests.rs` explores two callers racing that teardown, one
of which goes away at any moment while it waits for the turn or for its section. Every section that
began ends, two sections never overlap, none begins after the runtime stopped, and the runtime stops
only after the last section ended. Both are control-plane ordering checks without a memory-ordering
claim. The turn is an async mutex, outside Deloxide's tracked-lock detection. The owner test in
`src/application/session_service/tests/abandoned_installation.rs` and the public
`@abandoned_installation` scenario cover the stopped domain's teardown that a dropped drain-status
request handler began.

A node's licensing requests take one request turn, `LicensingRequests` in
`src/application/licensing/request_turn.rs`: an operator's statement through `foreground`, and an
automatic refresh, a resumed release or an activation's preparation through `background`. The turn
publishes how many operators wait for it through a watch, counting each request from the moment it
asks until it holds the turn or its statement stops waiting. The attempt holding the turn waits on
that watch, which observes every change after the value it last read: a release gives the turn back
while any operator waits, and a refresh between retries retries at once for every operator request
it has not been hurried for. One stored wakeup could not carry this: two operators asking together
leave one, and a release that took the turn between them never learned that the second still
waited. `shuttle_a_release_holding_the_turn_always_gives_it_back_to_a_waiting_operator` and
`shuttle_a_refresh_retry_holding_the_turn_is_always_hurried_for_a_waiting_operator` in
`src/application/licensing/request_turn_shuttle_tests.rs` race two operators against a background
attempt holding the turn; the model has no clock, so a request that reaches no attempt leaves an
operator waiting behind an attempt that never wakes, which Shuttle reports as a deadlock. The
checks found that schedule against the stored wakeup.
`shuttle_an_uncontended_operator_request_leaves_no_wakeup_for_the_next_attempt` requires that an
operator's own request never hurries the attempt it makes, and that nothing hurries or interrupts
the next attempt once every operator has had its turn;
`shuttle_a_notification_hurries_a_refresh_retry_but_never_takes_an_operators_place` that a service
notification hurries a refresh retry and never makes a release give its turn away; and
`shuttle_a_queued_background_attempt_consumes_the_notification_that_preceded_its_turn` that an
attempt's first retry keeps its backoff against a notification it already represents. This is a
control-plane ordering check without a memory-ordering claim. The turn, the watch and the
notification are asynchronous and outside Deloxide's tracked-lock detection; the owner tests beside
the turn replay the found order step by step.
An operator's release commits without the turn. The commits that end or depend on the activation,
the release, the start of a key rotation and a refreshed decision, take the same owner's
`activation_commit` order, an async mutex held only around their consensus writes. A holder of the
turn takes it after the turn and gives it back before asking the service anything, so the order
never waits for a request and adds no wakeup to the turn's protocol; the checks above still model
every wait and notification of the turn. The order is outside Deloxide's tracked-lock detection,
and the owner tests beside the turn show that a release's commit takes it while a refresh holds the
turn.

Consensus storage admits each Commands or Bulk working set through independent class-specific
turns before asking its memory class, and a working set returns its bytes before its turn passes.
Each Shuttle check holds one working set while a second admission waits for its turn and a progress
charge races both, then ends the held working set: the progress charge finds room at every
interleaving, the second working set is admitted, and the class ends with nothing reserved. The
Commands check charges an ingestor control call; the Bulk check charges snapshot progress. The real-storage owner tests
hold a chunk with an unread entry while a log read and a storage job wait behind it, and require
the control call's room while they wait. Like the chunk check, this is a control-plane admission
check without a memory-ordering claim, and its waits are outside Deloxide's detection.
Ordinary owner tests additionally poll request-envelope, staging and captured-reader admission
under held and queued Bulk charges: each additional allocation refuses without waiting and
releases its input. The public stopped-materialized-capture scenario exercises refusal, memory
release, a fresh successful backup and complete branch-local generator recovery on one and three
nodes. Its diagnostic workloads reach the surrounding storage lifecycle; Deloxide does not
observe the asynchronous admission waits themselves.

The checks below hold the scheduler-visible parts of each protocol to their invariants. Test
names are given relative to their owning module; the `shuttle` feature selects the modeled build.
A family of names means each member runs independently through the recipe.

| Protocol | Invariant and check |
| --- | --- |
| Application progress (`src/application/completion/progress.rs` and `src/application/completion/shuttle_tests.rs`) | `shuttle_a_barrier_that_observes_before_it_reads_sees_every_racing_report_and_advance` requires an advance or report racing a barrier's observation to wake that barrier. `shuttle_racing_reports_of_one_incarnation_keep_its_newest_progress` requires late reports to preserve every phase's newest revision. `shuttle_a_late_refusal_never_hides_the_graphs_an_incarnation_prepared_since` races a late report that an incarnation runs no graph against its report of a prepared revision and a waiter: the waiter always learns that the incarnation runs graphs, and the late report does not take that back. `shuttle_a_held_record_answer_sees_an_advance_that_races_it` requires an advance between a held record answer's read and its wait to answer it, leaving no waiter. `shuttle_an_owed_report_reaches_the_leader_once_after_its_link_returns` races an advance against the link to the leader returning: the leader ends up holding the newest record, and no tenure is answered the same record twice. `shuttle_the_leaders_held_view_answers_every_racing_report_with_the_newest_view` races two reports against a follower's held view exchange: each answer carries the newest view, and the two reports cost at most two answers. `shuttle_barriers_sharing_a_followers_exchanges_all_complete_and_leave_no_waiter_behind` runs two barriers on a follower over one view exchange and one record exchange per node: both complete, and once the exchanges end neither answering node holds a waiter. `shuttle_an_election_between_a_barriers_read_and_its_wait_ends_the_wait` requires an election racing a barrier that knows no leader to end its wait. All drive the production watch owners, the leader's view, the exchanges and the barrier, with model leadership and availability in place of consensus and gossip. |
| Leadership of a node without graphs (`src/application/leadership_hand_over.rs`) | `shuttle_a_leader_without_graphs_hands_over_once_whatever_it_learns_last` lets a node find that it cannot build its graphs, win an election, see a voter live and hold that voter's report of a prepared revision in any order: whichever comes last wakes the task, which asks the voters exactly once to elect that voter. It drives the production task and progress state, with model leadership and availability in place of consensus and gossip. |
| Rounds of a wait for a committed change (`src/application/completion/rounds.rs` and `src/application/completion/rounds_shuttle_tests.rs`) | `shuttle_a_report_between_two_rounds_is_seen_by_the_next_and_no_round_begins_before_its_predecessors_deadline` races a follower's readiness report against a wait whose rounds the check's clock may end once: the wait completes, a report that lands between two rounds is seen by the next round's first read, and no round begins before its predecessor's deadline expired, so the wait begins at most one round more than the clock's expiries. `shuttle_an_election_before_a_round_ends_the_wait_without_that_round` races an election against a wait for a follower that never becomes ready, with the leader read before every round and with an unconditional first round: the wait ends naming the new leader and begins no round once its leader read observed the election. Both drive the production round driver, revision barrier, progress state and readiness classification, with model leadership and availability in place of consensus and gossip. |
| A node's wait for another node's part of a revision (`src/application/runtime_reconciliation.rs` and `src/application/runtime_reconciliation/shuttle_tests.rs`) | `shuttle_a_recovery_racing_a_healthy_nodes_wait_is_followed_by_exactly_one_more_attempt` races the report of a node whose next try of a failed revision succeeds against the other node's wait, alone and beside an election that hides the live nodes for a while: whichever input shows the recovery last ends the wait, and exactly one more attempt begins, which applies the revision. `shuttle_the_failing_nodes_departure_racing_a_healthy_nodes_wait_ends_it` lets the failing node leave the live nodes instead, with the same end. `shuttle_an_election_or_another_failure_alone_begins_no_attempt` races an election and one more failure against the wait: once both landed, the node is at rest again and began no attempt. The changes set out as the first attempt meets the failure and, in a second case, as a pass of the wait read the live nodes, so that a change also lands after the pass read what it changes and before the wait blocks. No timer stands behind the wait, so a lost wake is a deadlock the model reports. The checks drive the production supervisor, revision barriers and progress state, with model leadership and availability in place of consensus and gossip. The production leadership watch reads OpenRaft's own channel, which no model replaces; a consensus owner test holds a new subscription to what follows it. |
| Authority delivery attachments (`src/application/domain_clock/attachments/tests.rs`) | `shuttle_attachment_replacement_and_stop_wake_the_exact_delivery_lifetime` checks that replacement and stop cancel the selected lifetime. `shuttle_an_attachment_survives_a_preceding_availability_snapshot` and `shuttle_a_duplicate_attachment_survives_a_preceding_availability_snapshot` require an attachment accepted during observation to survive the earlier availability read. These checks drive the production attachment owner; network delivery remains outside their scope. |
| Waiter registration and cancellation (`crates/primitives/src/tests/shuttle_races.rs`) | `shuttle_reaches_a_notify_waiters_published_between_a_read_and_the_registration` and `shuttle_reaches_a_send_between_a_read_and_the_subscription` require a waiter that reads before it registers to deadlock in some schedule, which shows the scheduler reaches a publication between the read and the registration; `shuttle_registering_before_reading_never_misses_a_notify_waiters` and `shuttle_subscribing_before_reading_never_misses_a_send` require the correct order never to lose one. `shuttle_reaches_a_broadcast_between_a_read_and_the_subscription` and `shuttle_subscribing_before_reading_never_misses_a_broadcast` hold the `broadcast` channel to the same pair, and `shuttle_reaches_a_wake_between_a_read_and_the_waker_registration` and `shuttle_registering_the_waker_before_reading_never_misses_a_wake` an atomic waker. `shuttle_a_notify_one_between_a_read_and_the_registration_is_kept_as_the_permit` shows a single notification's permit makes the other order correct for `notify_one`, and `shuttle_a_waiter_cancelled_as_it_is_notified_passes_the_notification_on` requires the surviving waiter to complete however a cancellation and a notification interleave. |
| Staging room (`crates/staging-room/src/room.rs`, `room/shuttle_checks.rs`) | `shuttle_a_withdrawn_wait_racing_its_grant_leaves_the_room_to_the_next` races the withdrawal of a wait against the file whose end grants it: the next request in line gets the room either way, and the area ends empty. `shuttle_a_copy_kept_while_someone_waits_gives_its_room_to_them` keeps a copy while a request for its room arrives, whichever comes first, and requires the request to be granted although the copy's owner lives on. `shuttle_copies_given_up_from_two_sides_are_all_dropped` lets two requests give up one kept copy each at the same time and requires both copies dropped and both requests granted, whoever drops them. `shuttle_promises_are_held_once_their_borrower_ends_and_a_new_one_once_they_end` lends the room of two promises to one file: both operations hold their room once it ends, and a third promise of the whole area is made once they end. `shuttle_a_claim_called_in_beside_borrowers_holds_its_room_without_waiting` calls a promise in while files go on borrowing: from then on the operation holds its room at once, twice in a row, and the waiting borrower gets it after it was lent again. |
| Execution budgets and blocking jobs (`crates/execution/src/tests.rs` and `crates/execution/src/cpu_semaphore_checks.rs`) | `shuttle_saturated_class_keeps_live_reservations_within_each_class_capacity` keeps live reservations within each class capacity, including optional state-read retention while Data is full; `shuttle_a_release_racing_a_waiting_request_always_serves_it` serves a request waiting for room in the node's total whenever a release or a hold's end that makes room races its wait; `shuttle_a_withdrawn_request_racing_its_grant_gives_back_everything` leaves nothing reserved and nothing waiting when a request is given up as it is granted; `shuttle_an_engagement_racing_a_waiting_request_serves_the_work_it_holds` serves work a quiesce engagement lets into the Quiesce Extra whenever the engagement races its wait; `shuttle_occupied_connector_leaves_ordinary_blocking_and_consensus_execution_untouched` keeps a held connector call from holding back an ordinary blocking call or the consensus lane; `shuttle_a_job_that_finds_every_permit_held_waits_until_one_frees` holds every job that finds its semaphore's permits held, however many already wait, until one frees; `shuttle_a_waiting_job_takes_the_freed_permit_ahead_of_a_later_job` grants the freed permit to the job that waited for it before a job that asks after it; `shuttle_a_withdrawn_waiting_job_gives_its_place_and_charge_to_the_job_after_it` returns a withdrawn waiter's charge, holding no permit, and hands its place to the job waiting after it; `shuttle_a_running_job_observes_cancellation_and_keeps_its_charge_and_permit_until_exit` balances a running job's charge and permit across cancellation; `shuttle_a_withdrawn_carrying_job_racing_its_permit_runs_or_hands_its_state_back` requires a carrying job whose caller withdraws it as a permit frees either to run, taking its state with it, or to hand its state back, never both and never neither; `shuttle_an_owner_sees_its_job_begin_and_end_waiting_for_a_permit` checks the owner's wait count; `shuttle_every_held_permit_of_one_semaphore_leaves_the_others_running` keeps each semaphore's permits independent; `shuttle_a_growing_job_that_ran_short_waits_for_its_charge_holding_nothing` grants a charge queued behind a growing job the room the job gave back before it waits for its larger charge; `shuttle_connector_admission_is_fifo_and_withdraws_a_cancelled_waiter` checks arrival order and withdrawal from the node-wide connector semaphore; `shuttle_consensus_storage_preserves_admission_order_and_returns_every_permit` checks ordered consensus admissions and permit return; `shuttle_submission_racing_worker_exit_never_strands_an_admitted_job` explores the consensus lane's submit/drain boundary. |
| Force-flush obligations (`src/runtime/force_flush.rs`) | `shuttle_two_participant_generation_waits_for_every_obligation` prevents completion before all participants live at publication complete and redelivers a dropped, unhandled completion; `shuttle_stale_completions_never_clear_a_newer_generation` prevents an old completion from clearing new work; `shuttle_published_generation_wakes_a_waiting_participant` catches a lost publication wakeup; `shuttle_participant_lifecycle_balances_obligations_through_close` balances `pending()` across subscribe, request, participant drop, and close. |
| What a running node held (`src/runtime/domain_drain/rehearsal.rs` and `src/runtime/domain_drain/rehearsal/shuttle_tests.rs`) | `shuttle_the_wait_ends_with_the_last_of_what_the_node_held_while_it_keeps_newer_work` releases a record, a relay's batch and an emitter's message around the wait's registrations and readings while a newer record and batch stay: the wait ends once all three left and never before. `shuttle_the_wait_outlasts_every_reader_that_has_not_taken_a_batch` has one reader take a relay's batch and another end without it at any moment around the readings: the wait ends once neither has it before it. `shuttle_the_wait_outlasts_every_planned_move_and_what_it_paused` lets two planned moves go of their units at any moment, one of which had paused a record: the wait outlasts both and the record. `shuttle_a_failed_publish_holds_the_wait_up_from_the_flush_to_the_end_of_the_retry` has the flush the wait asks an emitter for find its destination down, and lets the destination come back at any moment after that: the wait ends once the retry is over and never before, and asks each unit for one flush. |
| Topology publication retry (`src/application/partition_topology/retry.rs` and `src/application/partition_topology/retry/shuttle_tests.rs`) | Both checks run the watcher's production loop with a poll that never comes due, so a lost event leaves the loop waiting and fails the check. `shuttle_a_changed_input_allows_the_next_try_whenever_it_arrives` changes the inputs twice and lets a rehearsal fit, each at any moment: the loop reaches the inputs that can be published and tries the others at most twice each. `shuttle_a_fitting_rehearsal_allows_one_more_try_and_other_announcements_none` announces another domain's changes beside a rehearsal that fits, and once more right before the change that decides: the rehearsal allows exactly one more try, the announcements none, and the change is not missed behind them. |
| Topology publication turns (`src/application/partition_topology/turns.rs` and `src/application/partition_topology/turns/shuttle_tests.rs`) | `shuttle_publications_of_a_common_graph_node_take_turns_and_each_gets_one` lets three watchers publish that share graph nodes in a chain: no two that share one publish at once, each one comes to its turn, and every turn ends. A turn whose end wakes nobody leaves a watcher waiting and fails the check. |
| Ingestor intake (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestor_quiesce.rs`) | `shuttle_broker_ingestor_observes_engagement_during_dispatch`, `shuttle_paced_ingestor_observes_engagement_during_dispatch`, and `shuttle_request_ingestor_observes_engagement_during_dispatch` exercise host-loop engagement for memory pressure, entity gate, handoff, and shutdown: after engagement returns, no further payload dispatches, and a change during dispatch is observed. `shuttle_an_open_control_answers_intake_without_waiting_on_retained_payloads` keeps the open decision independent of a retained-payload lock. `shuttle_a_new_quiesce_ends_a_delivery_waiting_for_a_data_path_permit` and `shuttle_a_shutdown_ends_a_delivery_waiting_for_a_data_path_permit` race the engagement or the stop against a retained payload's delivery waiting for a data-path permit that never frees: the waiter registers before it reads, so the delivery always ends, and its payload is back at the front of the buffer counted as it was. `shuttle_a_new_quiesce_decides_again_on_a_live_payload_waiting_for_a_data_path_permit` and `shuttle_a_stop_ends_a_live_payload_waiting_for_a_data_path_permit` race a `BUFFER` engagement or the stop against a live payload waiting for such a permit: the wait always ends, a new decision becomes the one the payload is decided under next and its buffer retains it, counted with its bytes, and a stop leaves nothing retained. `shuttle_a_payload_racing_the_stop_of_a_paused_buffering_ingestor_is_retained_for_the_cut_or_dispatched` races a domain stop's intake engagement against a payload a paused `BUFFER` ingestor receives: a payload decided under the pause is retained and stays counted for the stop's teardown to discard and report, one decided once the stop holds dispatches and is never retained, nothing retained replays while the stop holds, polling ends and endpoint admission refuses, and a stop called off replays everything the pause retained. |
| Broker ingestor confirmation (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector.rs`, `src/runtime/ingestors/connector_acknowledgement.rs`, `src/runtime_ack.rs`) | `shuttle_a_drain_waits_for_the_transport_to_confirm_a_resolved_batch` lets a drain read the domain's ownership-handoff count at any point while the graph resolves the two confirmed roots of one batch in either order and the ingestor's transport takes a round trip to confirm the batch. Whenever the drain reads no outstanding work, every batch whose roots resolved has been confirmed, and the count returns to zero once it is. The check fails under a batch acknowledgement that releases the last root before the loop drops it, and under a root released as it resolves. |
| Refused payload confirmation (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector.rs`, `src/runtime/ingestors/connector_acknowledgement.rs`, `src/runtime_ack.rs`) | `shuttle_a_drain_waits_for_the_transport_to_confirm_a_batch_with_a_refused_payload` hands the broker loop a batch of one payload its codec refused, and a batch whose refused payload a dispatched one follows. The host consumes the refused payload through the production `BatchRoots`, which resolves its confirmed root at once, while the graph resolves the dispatched root, the ingestor's transport takes a round trip to confirm the batch, and a drain reads the domain's ownership-handoff count at any point. Whenever the drain reads no outstanding work, every batch whose roots resolved has been confirmed; the batch is confirmed and never rejected, and the count returns to zero once it is. The check fails under a consumed root whose completion is released as it resolves. |
| Broker ingestor reconnect (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector.rs`) | `shuttle_a_reconnect_discards_rejections_the_broker_redelivers` loses the connection of a `broker_redelivered` ingestor at any point, once or twice, while the host loop acknowledges two messages one at a time. The host never asks a connection to acknowledge or reject a delivery of a lost one. Every message is acknowledged exactly once, on the connection that delivered it, and each rejection a lost connection failed is discarded and counted exactly once. The check fails under a loop that retries the failed rejection after the reconnect. |
| Broker ingestor read interruption (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector_read.rs`, `src/runtime/ingestors/connector.rs`) | `shuttle_an_interrupted_broker_read_hands_the_host_every_message_it_took` lets a stop, or a suspension of intake, meet the broker loop at any point while its ingestor gathers a batch of up to three messages from a transport that delivers two. The host cancels the read and awaits it rather than dropping it: every message the ingestor took reaches the host's intake exactly once, and before the ingestor is suspended or closed, and the ingestor is never asked to read, suspend or close while a read the host dropped is still in flight. The check fails under a loop that drops the read it stops waiting for. |
| Broker ingestor read beside a waiting flush (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector_read.rs`, `src/runtime/ingestors/connector_transport_service.rs`, `src/runtime/ingestors/connector.rs`) | `shuttle_a_broker_read_that_gives_way_to_a_waiting_flush_loses_no_message_and_no_flushed_row` runs the production broker loop over a transport whose session the loop has to drive. The relays behind its host fill at any point after the first message, and drain while the ingestor stops. Whatever meets the full relays, the intake of a batch or a flush that falls due inside the next read, the loop services the session while it waits. Every message the ingestor took reaches the host's intake exactly once and before the read that took it ends, every flush that began hands its rows on, and the loop hands on all it took in before it closes the transport. |
| Unacknowledged intake accounting (`src/runtime/ingestors/composition_shuttle_tests.rs`; `src/runtime/ingestors/connector.rs`, `src/runtime/ingest_group.rs`) | `shuttle_a_payload_a_composed_unit_read_stays_in_hand_until_its_route_holds_it` composes a unit through the production path, hands it one payload its transport never presents again, and reads the unit's admitted work at any point while a stop of its domain engages and is called off. Once a reading found the payload, every later one finds it until its route holds its row. `shuttle_a_stops_drain_finds_a_replayed_payload_or_leaves_it_retained` engages the stop around the replay of a payload an ended pause had retained. When the stop's drain first reads no admitted work, the payload has reached its route or is still retained; no row reaches the route afterwards while the stop lasts, and the payload arrives exactly once after the stop is called off. The first check fails under a group that stops counting once its payload is decoded, and the second under a replay that counts nothing. |
| What a pause kept for the next copy (`src/runtime/ingestors/kept_payload_shuttle_tests.rs`; `src/runtime/entity_gate.rs`, `src/runtime/ingestor_start.rs`, `src/runtime/ingestor_quiesce.rs`, `src/runtime/ingestors/connector.rs`, `src/runtime/ingestors/connector_retained.rs`) | Each check starts a unit through the production path, and a pause of it retains three payloads. `shuttle_what_a_pause_kept_for_a_unit_reaches_its_next_copy` and `shuttle_what_a_pause_kept_for_a_unit_that_acknowledges_reaches_its_next_copy` end the hold behind the pause at any point while the copy stops and the next one starts. The next copy delivers every retained payload exactly once, in the order they arrived and before the payload it reads itself; nothing is dropped and nothing stays behind. In the first check nothing acknowledges what the unit reads, and one more payload that the first copy read as the pause ended arrives too. `shuttle_what_a_pause_kept_goes_ahead_of_what_its_unit_reads_as_the_pause_ends` lets one more payload reach the running copy as the pause ends, and it arrives after the retained ones. These three decode in the loop and in a job of its own, for which the loop waits. `shuttle_a_batch_that_meets_the_end_of_its_pause_keeps_its_order` ends the pause at any point while the host takes in an acknowledged batch of three payloads, which arrive in their order. The checks fail under a hold release or a stop of the copy that ends the control, under a copy that starts with a control of its own, under a host that takes in what it has in hand ahead of what is retained, and under a stop that cuts unacknowledged input the copy has begun to decode. |
| The last read of a quiesced ingestor (`src/runtime/ingestors/intake_drain_shuttle_tests.rs`; `src/runtime/ingestor_quiesce_reads.rs`, `src/runtime/ingestors/connector.rs`, `src/runtime/ingestors/connector_paced.rs`) | Each check composes a unit through the production path, presents one payload to its transport and begins one of six planned operations meanwhile: a domain stop, a shutdown, the rebuild of a paused domain, a backup's cut, an alteration or a planned move. The host sees the payload as soon as the unit took it, or only after the operation's drain looked at the node once, as when a connector decodes a whole answer on the loop's own task. The check drives that operation's production drain, and requires that no row reaches the route after the drain first found nothing left. Once the operation is called off, the payload arrives exactly once. `shuttle_a_drain_waits_for_what_a_broker_unit_is_reading` covers a Kafka and a NATS subject unit whose pause suspends them, `shuttle_a_drain_waits_for_what_an_acknowledging_unit_is_reading` a Kafka unit that waits for acknowledgements and an MQTT unit whose pause retains what it goes on reading, `shuttle_a_drain_waits_for_what_a_polled_unit_is_reading` a paced HTTP request unit, and `shuttle_a_drain_meets_a_unit_that_reads_through_its_pause` a NATS subject and an HTTP request unit whose pause already retained the payload. `shuttle_an_operation_finds_a_row_on_its_way_out_of_a_read` moves rows from their reads' count to the unit's work while the operation looks at the node again and again, and requires that no look finds nothing. `shuttle_a_pause_finds_a_payload_in_hand_or_decides_on_it` hands the host of a NATS subject unit, and of an MQTT unit that waits for acknowledgements, payloads while a pause begins that lets the unit read on, and requires that no row of a payload reaches the route once a look at the paused unit found nothing in hand. |
| Broker ingestor rate-limit hold (`src/runtime/ingestors/connector_shuttle_tests.rs`; `src/runtime/ingestors/connector_read.rs`, `src/runtime/ingestors/connector.rs`) | `shuttle_a_spent_allowance_holds_the_broker_loop_back_through_a_quiesce_until_it_returns_or_the_ingestor_stops` runs the production broker loop while the allowance is spent and a message waits in the transport. The connector services the transport without taking the message. A quiesce change cancels that service, brings the loop back to ask for its budget again and starts fresh maintenance while the allowance remains spent. After the allowance returns, the service ends and the loop reads the waiting message. A stop cancels maintenance and closes the connector before the hold's deadline. The check observes the order of maintenance, read and close across those transitions. |
| Relay dispatch gate (`src/runtime/relay_channel_shuttle_tests.rs`) | `shuttle_dispatch_permits_never_overlap_a_quiescent_lease_and_release_frees_every_waiter`, `shuttle_overlapping_gate_leases_all_release_before_dispatch_resumes`, `shuttle_expired_gate_fence_frees_every_waiter_without_reporting_quiescence`, `shuttle_canceled_dispatch_returns_its_permit_to_the_gate_fence`, `shuttle_dispatches_parked_behind_a_lease_wake_only_on_its_release`, and `shuttle_a_hold_of_a_relay_and_one_of_its_state_each_free_only_their_own_waiters` hold the fence, lease, expiry, cancellation, state-read hold, and waiter contract; in-flight dispatches drain before quiescence. |
| Relay places and turns (`src/runtime/relay_boundary_shuttle_tests.rs`) | `shuttle_a_smaller_capacity_keeps_what_the_relay_holds_and_still_wakes_its_senders` shrinks a full relay while two producers wait: what the relay holds is read first and in its order, each producer's batches follow in theirs, and no producer is forgotten. `shuttle_senders_wait_for_the_slowest_reader_and_never_for_one_that_left` withdraws at any point a reader that never reads, while another joins: senders wait for the slowest reader only as long as it is there, and the one that joined gets every later batch in order. In `shuttle_a_sender_gets_its_turn_once_every_reader_of_a_full_relay_left` both readers of a full relay leave without reading: the waiting batch enters once both are gone, and each source hears one answer. `shuttle_a_reader_that_ends_holds_back_no_sender_and_its_batches_are_refused` ends a reader's task with a batch unread and nobody after it: no producer waits for it, and each source hears that its batch was not processed. |
| Relay readers under a change (`src/runtime/relay_boundary_shuttle_tests.rs`) | `shuttle_a_send_waits_for_an_attached_consumer_move_and_is_acknowledged` races a send against a swap that takes one of two attached readers off the node: the batch is inside before the swap holds the gates and reaches both, or waits for the swap and reaches the one that stays, is never refused, and its source hears that it is done. `shuttle_a_detached_consumer_joins_during_attached_backpressure` lets a reader join while a sender waits for the attached one: it gets the waiting batch once, and not the one that was inside before it came, whether it reads the whole relay or one partition. `shuttle_a_reader_that_registers_as_the_one_before_it_ends_reads_on_or_starts_afresh` registers a reader's successor just as its task ends: the successor reads the batch the task left, or its source hears that it was not processed. `shuttle_a_partition_handoff_fences_its_delivery_and_materialized_reads_while_its_sibling_flows` holds one partition for a move while the batches of its sibling keep flowing. `shuttle_a_relay_that_stops_taking_leaves_every_batch_it_took_to_its_readers` lets a reader look once more after the relay stopped taking: it misses no batch the relay took. `shuttle_a_dropped_reader_racing_a_send_releases_each_share_once`, `shuttle_drop_captures_a_consumer_departure_racing_relay_destruction`, and `shuttle_a_drop_racing_a_cut_batch_counts_each_message_once` count each batch a `DROP` discards once and answer its source. `shuttle_unplaced_and_replaced_consumer_races_owner_fanout` preserves unplaced-consumer backpressure across replacement. The checks of the gates and of the routes to other nodes are under [Dispatch-gate engagement](#dispatch-gate-engagement). |
| Deferred swap handoff (`src/runtime/relay_boundary_swap_handoff_shuttle_tests.rs`) | `shuttle_deferred_handoff_preserves_fifo_order_and_transit_accounting_across_publication` races a producer deferring batch 1 under an active lost-owner handoff against replacement local owner publication, swap hold release, and a post-swap producer sending batch 2 on the same branch: the consumer always receives `[1, 2]` in strict FIFO order, transit counts stay non-zero until receipt and settle to zero afterwards, and acknowledgements never resolve prematurely. `shuttle_deferred_handoff_survives_failed_swap_rollback_and_drains_on_retry` races a rolled-back forced-recovery swap against a retry swap that defers a second batch and publishes local ownership: batch 1 is never refused across rollback, remains counted in transit, and both batches drain in `[1, 2]` order on retry. `shuttle_deferred_handoff_settles_cleanly_on_drop_and_retirement` races batch deferral against concurrent `mark_dropped` and `retire_channels`: every acknowledgement resolves cleanly (`Ack` on drop, `NoAck` on retirement) and transit returns to zero. `shuttle_planned_move_handoff_waits_for_publication_and_hold_release_in_fifo_order` races a stopping producer delivering batch 1 while a planned move's `OwnershipHandoff` gate is closed against route publication, planned-hold release, and a post-swap producer sending batch 2 on the same branch: batch 1 hands off immediately without deadlocking on the closed gate, never reaches the consumer before the coordinated hold ends, preserves `[1, 2]` FIFO order, and settles transit to zero. `shuttle_planned_move_handoff_survives_rollback_without_touching_stale_owner_until_retry` races a rolled-back planned-move swap against a retry swap that defers batch 2, publishes routes, and releases the hold: batch 1 never delivers onto stale pre-move routes during rollback, is never refused, and both batches drain in `[1, 2]` order on retry. |
| Relay admission from another node (`src/runtime/relay_boundary_shuttle_tests.rs`) | `shuttle_a_routed_batch_is_counted_before_its_admission_is_reported` races a batch the owner routed here against a drain that reads the relay and then its reader's node: from the report of the admission until the reader has finished the batch, every reading finds it. `shuttle_an_owner_delivery_counts_from_its_admission_and_waits_at_a_hold_as_its_senders_do` races a batch delivered to the relay's owner here against a hold that waits for the relay to empty: the hold counts exactly what entered before it, which the reader takes while the gates stay closed, nothing enters meanwhile, and what came too late enters afterwards. |
| Relay deliveries and the change their route came from (`src/runtime/relay_receiving_shuttle_tests.rs`) | Each check races a node's installation of a revision that moves the relay to this node, leaves it with its owner, or changes nothing of its domain. `shuttle_a_held_delivery_ends_with_the_change_its_route_came_from` holds a delivery to the relay's owner on a node that is behind the delivery's revision: whenever the change comes, and however many revisions the node installs at once, the delivery is taken in exactly when the relay moved here and is given back otherwise, never before this node knew the revision. `shuttle_batches_given_back_go_on_with_the_next_revision` lets the batches of two branches wait for a later route after they were given back: both go on, along a route that names the change. A wait that missed the change would leave its task waiting for good, which Shuttle reports as a deadlock. |
| Installations that wait for work in hand (`src/runtime/installation_wait_shuttle_tests.rs`) | `shuttle_a_batch_in_the_way_of_an_installation_always_learns_of_its_wait` lets an installation wait for a batch that itself waits for the node's next route, while other waits in the same domain and in another one come and go: the batch learns of the wait whichever of the two begins first, and the node says no longer that it waits once every wait ended. A batch that missed it would leave both waiting for good, which Shuttle reports as a deadlock. `shuttle_an_installation_finds_the_batch_its_unit_takes_meanwhile` lets a unit take its batch out of the relay while the installation looks whether the unit has work in hand: the look finds the batch unread, in the unit's hand or both, never in neither place. |
| Relay branch parts (`src/runtime/relay_binding_shuttle_tests.rs`) | Each check races a sender that binds to its branch against one other change of the part it binds to. `shuttle_senders_that_bind_at_once_share_one_part`, one of which asks the node for the branch's lifetime. `shuttle_a_binding_racing_its_branchs_end_gets_a_part_that_takes_its_batch`, after which nothing of the branch is left once nobody uses it. `shuttle_a_binding_racing_the_return_of_its_key_keeps_the_two_branches_apart`, each with a part of its own. `shuttle_a_late_batch_racing_the_last_one_before_it_never_gets_a_part_that_left`, for the one part that the batches of branches already gone share. `shuttle_a_binding_racing_the_partitions_next_service_gets_the_part_that_one_holds`, which knows what the next owner's table says of the branch. `shuttle_a_binding_racing_a_capacity_change_gets_a_part_of_the_new_capacity`. `shuttle_a_binding_racing_a_drop_gets_a_part_that_ended_with_the_relay`, in which nothing waits. |
| Batches a relay part sends to other nodes (`src/runtime/relay_part_shuttle_tests.rs`) | `shuttle_a_moved_reader_gets_every_batch_once_and_in_order` moves a reader to another node while batches for it are on their way: whichever its former node still took, the rest follows it in order. `shuttle_a_later_branch_follows_the_last_batch_of_the_one_before_it` ends a branch and creates its key again while the last batch of the ended one is on its way: the next branch's batch goes after it. `shuttle_a_late_sender_never_displaces_the_way_the_others_share` replaces the owner's route just after a sender read it: that sender's channel ends with the route it read and never displaces the one the branch's other senders share. `shuttle_a_relay_that_ends_answers_every_batch_and_ends_every_run` and `shuttle_a_part_that_stops_taking_still_delivers_every_batch_it_took` end the relay, or stop its intake, beside runs under way: every source hears what became of its batch, and no run waits for one that will not come. `shuttle_a_part_leaves_an_ended_branch_with_its_last_use` lets a part leave its branch exactly when the branch has ended and nothing uses the part any more. `shuttle_a_session_gets_what_an_ending_branch_left_once` ends a branch while a session reads its batch: the session gets the batch once, and the batch gives up its place. |
| Branch readers of a relay (`src/runtime/relay_branch_readers_shuttle_tests.rs`) | `shuttle_the_tasks_of_a_branch_read_each_batch_once_and_in_order` attaches a branch's task, detaches it and attaches the next one at any point of a sender's batches: the tasks together read each batch once, in the order it was sent. `shuttle_a_late_batch_of_an_earlier_lifetime_is_read_before_those_sent_after_it` lets a sender bound to an ended lifetime put its last batch there and the later ones into the key's next lifetime: the task of that lifetime reads all of them in order. `shuttle_a_reader_that_a_change_replaces_loses_none_of_its_batches` replaces a unit and its branch's task under a change that holds the reader: the next ones read what the former left first, and no batch is refused. `shuttle_a_reader_that_is_gone_answers_for_each_batch_it_did_not_read` and `shuttle_a_dropped_reader_gives_back_each_batch_its_branch_did_not_read` end the reader, by its tasks or by a `DROP`: each source hears one answer, and the relay holds none of the batches any more. |
| Input that waits for its branch (`src/runtime/processor_branch_task/waiting_input_tests.rs`) | `shuttle_a_batch_is_taken_or_refused_once_while_its_branch_lets_go_and_reads_on` drains a branch in the partition's table and then names it again under the same lifetime while a producer goes on sending: the branch takes each batch once and in order, or the unit refuses it once, and none is left in the relay. |
| Hold engagement across a relay's writer and owner (`src/runtime/relay_boundary_hold_shuttle_tests.rs`) | `shuttle_a_hold_engages_while_a_writer_on_another_cluster_node_sends_into_a_relay_it_closes` races a hold that engages on the cluster node of a relay's writer and on the relay's owner, one after the other and in either order, against the writer's batches. The relay holds one batch, and its reader takes batches throughout or none before both fences are there. Both fences complete, because a batch that waits for the relay's place holds up neither, and every batch then reaches the reader exactly once, in the order it was sent, and is acknowledged. The check models the writer's channel and the owner's receiving lane; the gates, the relay's part and its entrance are the production ones. |
| Local drain observation (`src/runtime/local_drain_shuttle_tests.rs`) | `shuttle_a_batch_published_while_a_drain_observes_is_never_missing_from_it`, `shuttle_a_batch_a_reader_takes_while_a_drain_observes_is_never_missing_from_it`, and `shuttle_a_batch_a_relay_hands_on_while_a_drain_observes_is_never_missing_from_it` race a batch moving from a node into a relay, from a relay into a reader's node, and from a relay's transit into its unread batches against one drain observation of the production read order: the observation shows the batch, or the relay's admission when the move went against the order of its reads. `shuttle_a_message_a_flush_resumed_is_seen_by_a_drain_that_sees_the_flush_complete` races a force flush that resumes a parked message and completes its obligation against the observation: one that sees the obligation complete sees the message as admitted work. |
| A drain beside an owner with more work (`src/runtime_drain_count/shuttle_tests.rs`; `src/runtime_drain_count.rs`) | `shuttle_an_owner_with_more_work_to_start_lets_a_drain_end_and_goes_on_after_it` has an owner start one item after another that nobody waits for, as a statement's pages do, while a drain registers with the count: the drain waits for the work it found and at most the one item whose start it raced, and the owner goes on once the drain has ended. |
| Changes of state rows (`src/runtime/state_change/{shuttle_tests,tables_shuttle_tests}.rs`; `src/runtime/state_change/{mod,tables,keys,records,branch,lookup}.rs`) | Each check runs a page of a statement over the production unit: a delete over the supervisor and branch tasks of a deduplicator, and a delete or an update over the state task of a materialized relay. `shuttle_a_statement_and_the_owner_of_the_state_agree_on_every_change` races the withdrawal of a change with its beginning: exactly one side decides, and the statement learns which. `shuttle_a_branch_forgets_the_chosen_key_and_none_that_arrives_beside_the_change` races a batch with the removal: the chosen key goes, a key that arrives stays, and the batch is settled once. `shuttle_a_change_that_meets_the_end_of_its_branch_is_applied_before_it_or_not_at_all` races the end of the branch, and `shuttle_a_branch_its_partition_removes_during_a_statement_is_changed_or_absent` its removal by the partition. `shuttle_a_statement_called_off_half_way_leaves_exactly_the_rest_to_the_next_one` has two statements delete the same keys beside an arriving record and calls one off: it counts exactly the keys that went by then, and the other one the rest. `shuttle_a_statement_beside_a_planned_move_changes_each_branch_once` hands the unit over in the middle. `shuttle_a_commit_waits_for_no_further_step_of_a_statement_and_ends_it_truthfully` holds and drains the unit for a commit and then ends it: the drain waits for the step in hand, none begins while the hold stands, and the statement counts exactly the keys that went before. `shuttle_a_statement_waits_while_its_domain_rests_and_goes_on_after_it` pauses the domain: once the unit has no work left, its state stays as it is, and the statement goes on by itself after the pause. `shuttle_a_statement_whose_domain_stops_reports_no_branch_it_did_not_reach` stops it, so the unit and its branches end with their clock: the statement learns that the unit ended, reports none of its branches as failed, and counts exactly the keys that went. `shuttle_a_statement_drops_the_record_it_judged_and_never_a_newer_one` races a newer record with a delete. `shuttle_a_statement_corrects_the_record_it_judged_and_never_a_newer_one` races a newer and an older record with an update that adds to a field: the newer one stays, with the addition or without it but never with a value computed from the record it replaced, and the older one never replaces a corrected record. The next three run a delete and an update. `shuttle_a_record_whose_branch_is_removed_during_a_statement_goes_once` races the removal of the record's branch, after which no correction brings the record back, and `shuttle_a_relay_that_ends_during_a_statement_keeps_exactly_the_records_not_counted` the end of the state task: the statement counts exactly the records the next task finds changed. `shuttle_a_record_that_moves_beside_a_statement_is_changed_or_left_to_its_new_unit` races the claim of a record by the unit its key belongs to now: the record is changed where it was and the claim takes the corrected one or finds none, or it moves as it was and is left to that unit, never counted and left unchanged. `shuttle_a_statement_never_passes_over_a_branch_its_unit_takes_over` runs two statements beside a branch that moves to their unit, with a direct and an inherited count, on a node that knew the branch before or missed even how it began. The schedule picks for each step of the move whether the node hears of it, gets the owner's complete table instead, or misses it. Each statement has the tables confirmed as often as it needs to and then chooses its page. Once the unit began to take the branch over, every page has the branch, and where the count places the keys, every page has it from the start. The owner tests in `src/runtime/state_change/tables_tests.rs` hold a statement to the questions it asks: one for all its pages, two for each owner during a change, none that anybody else waits for, and new ones for the unit's next task. Those in `src/runtime/state_change/keys_tests.rs` play a unit in which the task of one branch ends beside the statement, or had ended before it: the page names the branch while its keys are still there, leaves it alone once another lifetime of its key began, and changes no branch a second time. One of them holds the unit for a commit: the page asks no branch for anything until the hold ended. |
| Relay subscription definitions (`src/runtime/relay_subscription.rs`) | `shuttle_an_attachment_racing_a_redefinition_is_refused_or_closed_by_it` races a subscriber's attachment against a redeclaration of the relay with a field that became sensitive: the attachment is refused, or the redeclaration closes the receiver it attached, so no subscriber describes rows by a replaced definition. |
| Memory class order (`src/runtime/materialized_snapshot_tests.rs` and `src/application/observation/inspection_pages_tests.rs`) | `shuttle_a_transferred_open_and_a_state_read_holder_that_needs_bulk_both_end` opens a container that another node transferred while another operation holds State Read and requests all of the Quiesce room. `shuttle_a_census_read_and_a_state_read_holder_that_needs_bulk_both_end` reads a relay census while another operation holds State Read and requests all of Commands. Both checks end with every charge returned. The decoder and census wait for State Read before they take their working memory. |
| Restores beside each other (`src/runtime/window_state/restore_tests.rs` and `src/runtime/state_replication/unit_restore_tests.rs`) | `shuttle_windows_restored_beside_each_other_all_end` restores three windows, and `shuttle_relays_prepared_beside_each_other_all_end` prepares two relays of two units each, in a state-read class that holds one window or one unit. Whichever takes room first, every window and every unit restores whole and every charge is returned: no restore waits for room of the class while it holds part of it. The first check fails under a window that takes each section's share as it opens the section, and the second under a prepared unit that keeps the room it was opened in. |
| Materialized dependency waits (`src/runtime/materialized_read.rs`) | `shuttle_a_parked_message_is_woken_by_the_materialized_state_it_waits_for` races the arrival of the state a `REQUIRED WAIT` message is parked on against the processor branch reading it and parking: the wait registers before the read, and again before every retry, so the arrival always wakes it. |
| Domain routing waits (`src/runtime/domain_execution.rs`, `domain_routing_shuttle_tests.rs`) | `shuttle_a_routing_published_between_a_waiters_check_and_its_wait_is_never_missed` races a held delivery's wait for its domain's routing against installation publishing another domain's routing and then its own: the wait registers before it reads, so the publication wakes it, and it ends with exactly its own domain's routing. |
| Client emitter retention (`src/runtime/client_emitter_shuttle_tests.rs`) | `shuttle_consumer_loss_and_ack_race_release_one_retained_delivery` and `shuttle_publish_cancellation_and_ack_race_release_one_retained_delivery` release each retained delivery once. `shuttle_a_consumer_ended_at_its_ack_timeout_hands_its_reader_nothing_after_the_end` races a reader's request for the next attempt against its consumer's end at `ACK TIMEOUT`: the reader takes at most the attempt handed to it before the end, which was taken back, and reads nothing after it, and the delivery stays retained until its publisher cancels it, which leaves its bytes in no line or reader. |
| Client consumer queues (`src/application/client_consumers_shuttle_tests.rs`) | `shuttle_a_relay_asks_for_the_next_delivery_only_once_its_client_took_the_last_one`, `shuttle_a_client_that_stops_reading_ends_the_relay_however_far_its_next_delivery_came` and `shuttle_a_stream_that_ends_withdraws_the_delivery_its_client_has_not_read` hold a forwarded consumer's relay to at most one delivery its client has not read, reading each once and in order, and to withdrawing it once the stream ends. `shuttle_a_consumer_that_ends_withdraws_the_delivery_waiting_for_its_client` races a client's read against its consumer's end: the client reads the waiting delivery or the end, nothing after the end, and no queue keeps the delivery's bytes. |
| Admission and cancellation of a request (`src/application/session/admission_shuttle_tests.rs`; `src/application/session/admission.rs`) | `shuttle_a_request_is_called_off_exactly_when_it_was_admitted_before_its_cancellation` races a request that answers its own cancellation against its client's cancellation and the end of its session. Both are told the same: a request reported as not admitted never is admitted, and an admitted one wakes from its wait for a calling-off. |
| The end of a sync (`src/application/domain_sync/registry_shuttle_tests.rs`; `src/application/domain_sync/registry.rs`) | `shuttle_a_sync_is_either_called_off_or_ended_and_listed_until_then` sends a running `SYNC` again under the same execution reference while its first run ends, and has another session cancel it. The second run calls the first one off and stays on the list until it ends itself, whenever the first one leaves. A run ends by itself exactly when nobody was told that it is called off. |
| Client producer credit (`src/application/session/producers_shuttle_tests.rs`) | `shuttle_a_credit_waiting_for_room_racing_its_producers_release_hands_its_pump_one_outcome` races a credit waiting for room in a full `intake` pool against room freeing and the producer's release: the pump receives one outcome, a charge of exactly the credit's bytes or none, and the pool gets every byte back. `shuttle_a_credit_whose_pump_stops_returns_its_memory_whichever_comes_first` races the same wait against the pump's stop: a charge that finds the pump gone, or is dropped with its queue, returns its bytes. |
| Assignment authority and state updates (`src/runtime/state_store_shuttle_tests.rs`, `materialized_state.rs`, `kafka_offset_state.rs`, `kafka_offset_state/unit_originator.rs`) | `shuttle_a_rebind_yields_until_the_operation_admitted_under_its_replaced_binding_finishes` and `shuttle_no_operation_admitted_under_a_superseded_binding_outlives_its_superseding_rebind` fence admitted work even when generations reuse an even or odd counter. `shuttle_snapshot_installation_never_overlaps_origination_or_a_capture` keeps exclusive installation apart from originators and captures. `shuttle_an_originator_update_proceeds_while_the_assignment_barrier_is_held` and `shuttle_a_committed_offset_proceeds_while_the_assignment_barrier_is_held` keep ordinary admitted updates, and a commit's wait for its replica quorum, independent of a capture's barrier. `shuttle_a_save_that_ends_beside_a_newer_one_never_takes_it_back` has a relay's replica count a copy of its owner as stored while the relay's checkpoint writer ends a save of rows from an earlier owner history: what the replica reports as stored never falls behind the copy. `shuttle_a_kept_unit_commits_through_every_rebind_of_its_offsets` has a unit that keeps running hold the successor of every rebind before that rebind's barrier is released, so no commit of it is refused, and `shuttle_a_stopped_unit_never_replaces_what_its_successor_committed` keeps a unit no rebind hands a successor refused. `shuttle_a_stop_ends_every_wait_of_a_unit_another_node_took_over` and `shuttle_a_drop_or_enforced_stop_ends_every_wait_of_a_unit` race the watch mark a stop puts on a taken-over, dropped, or enforced-stopped unit against two commits of it and against a replica that still reports the first one and stays silent about the second: every wait ends with its cause's typed `StateReplicationError`, also one that registers meanwhile or begins afterwards, a commit whose position the replica held before the wait ends confirmed, and none ends confirmed without the replica. |
| ACK tree (`src/runtime_ack.rs`) | The `shuttle_tests` checks `concurrent_attachment_and_final_ack_leave_exact_tracking`, `concurrent_wait_and_active_ack_exempt_the_remaining_root`, `concurrent_wait_release_and_completion_leave_no_tracking`, `attachment_losing_its_reservation_to_completion_resolves_no_share`, `attachment_losing_its_reservation_to_completion_parks_no_share`, `wait_release_racing_the_last_active_ack_holds_domain_and_ingestor_handoff_once`, `attachment_racing_the_last_active_share_into_wait_publishes_one_active_share`, and `parked_remote_progress_survives_a_racing_heartbeat_and_resumes_once` keep pending, active, and handoff counts exact across attachment, `REQUIRED WAIT`, and remote progress. `concurrent_success_and_failure_choose_one_terminal_transition`, `fan_out_across_ingestors_with_a_failing_root_resolves_each_root_once_with_exact_counts`, and `parked_and_fanned_out_roots_hold_exact_counts_at_every_quiescent_point` require one terminal result per root, one observed completion, and zero outstanding counts after resolution. `a_confirmed_root_stays_counted_until_its_owner_confirms_and_releases_once` races a confirmed root's resolution with its owner taking the resolution and dropping its completion: a resolution the owner holds keeps the root counted and counted as confirming, and the counts, the confirming one included, are released exactly once, after both. |
| Older acknowledgement roots (`src/runtime_ack/older_roots.rs` and `src/runtime_ack/older_roots/shuttle_tests.rs`) | `shuttle_the_wait_ends_with_the_last_older_root_while_newer_ones_begin` finishes the root a wait is for while others begin, one of which stays: the wait ends once the older root finished and never before. `shuttle_a_root_of_an_ended_wait_wakes_the_next_one` withdraws a wait at any moment and lets a root that joined it finish: the next wait counts that root as an older one and ends. `shuttle_roots_that_park_beside_a_wait_keep_every_count_exact` parks and finishes roots on both sides of a wait: the tracker's counts and the group's stay exact, and a wait that accepts parked roots ends although one stays parked. |
| Forwarded acknowledgement sweep (`src/runtime/remote_dispatch_shuttle_tests.rs`) | `shuttle_a_terminal_outcome_racing_the_final_sweep_resolves_the_share_once` races the receiver's terminal outcome against the sweep that gives up a forwarded share whose receiver run ended: exactly one of them removes it, and the root delivers that one's outcome. `shuttle_a_report_racing_the_sweep_of_an_ended_run_never_keeps_its_share` races a report against the same sweep: whether the report reached the share first or found it removed, the sweep fails the share of an ended run once. `shuttle_a_first_claim_racing_a_sweep_is_counted_by_that_sweep_or_the_next` registers and admits a share of an already ended run beside a sweep, which gives it up or leaves it to the next sweep, which does. `shuttle_a_sweep_waits_for_no_position_a_side_has_not_claimed` holds an unclaimed position's guard while a sweep and a report complete, and the share of a live run stays pending. `shuttle_retained_deliveries_keep_their_policy_and_late_sweeps_skip_missed_ticks` races a longer installed policy against the sweeps of a delivery that never reports admission, which still ends at the admission bound it captured. `shuttle_a_delivery_learns_that_its_records_returned_however_the_last_one_ends` races a delivery that asks for the return of its two records against the answer that ends one of them and the answer, sweep or shutdown that ends the other: the delivery is always told, and never before both have ended. |
| Acknowledgements on their way (`src/application/domain_stop/drain/shuttle_tests.rs`, `src/runtime/domain_stop/shuttle_tests.rs`, `crates/interconnect/src/connection/incoming/shuttle_checks.rs`) | `shuttle_a_stop_rests_only_once_the_source_of_a_delivered_record_confirmed_it` passes one row from the node of its ingestor to the node of its emitter, or lets a retry there deliver it, and passes its acknowledgement back, through the production roots, work counts and receive queue, while the owner's release, confirming and settling steps ask both nodes at once. Each schedule picks a party that takes long, or none: the watch that sends the outcome, the receive queue, the application, the source or the settling question. When the production rest rule lets a round rest, the ingestor has confirmed the row, unless the retry still holds it. The check fails when a settling step reads before the application applied what had arrived, when a forwarded row's root releases its counts as it resolves, and when the motion leaves out the acknowledgements that resolved. `shuttle_a_stops_view_never_overlooks_an_acknowledgement_on_its_way` reads views while a holder answers for its row and lets go of it, and requires every quiet view to follow the confirmation. `shuttle_a_stops_view_never_overlooks_a_batch_a_graph_node_takes_from_its_relay` lets a graph node take a batch from its relay while a view reads, and requires the view to find the batch at one of the two; it fails when the view reads the graph nodes first. `shuttle_a_view_finds_a_forwarded_row_gone_only_once_the_node_answered_it` delivers a forwarded row to a relay with and without a consumer, and requires that nothing sets out from the node after a view found the row gone. `shuttle_a_wait_ends_only_after_everything_that_had_arrived_was_applied` and `shuttle_a_wait_ends_when_the_applications_end_goes` hold the receive queue's wait against senders and an application that run at the same time. |
| Entity gate and node quiesce (`src/runtime/entity_gate_shuttle_tests.rs`) | `shuttle_an_entity_gate_hold_fences_every_relay_and_admits_no_work_until_it_is_released` requires admitted work to drain before quiescence and prevents new admission while closed. `shuttle_a_work_item_parked_for_materialized_state_is_never_missing_from_a_drain` and `shuttle_every_node_quiesce_gauge_withdraws_exactly_what_it_contributed` keep parked, buffered, and branch work counted without underflow and back to zero. `shuttle_every_engagement_waiter_wakes_and_exactly_one_release_takes_the_hold`, `shuttle_a_hold_dropped_before_its_fence_completes_reopens_every_relay_it_engaged`, and `shuttle_a_failed_engagement_wakes_every_waiter_with_its_failure` cover release, drop, and failure. `shuttle_releasing_an_ownership_handoff_wakes_every_waiter_frozen_by_it` holds release-before-wake; `shuttle_an_ownership_handoff_freeze_observation_registers_before_its_read` holds register-before-read against that release. `shuttle_taking_up_a_hold_as_its_deadline_ends_it_either_keeps_it_or_is_refused` races the coordinator that takes a planned move's hold up with the deadline that ends a hold nobody took up: the hold is kept past the deadline or refused, never both, and its release always ends the task that waits for its end. `shuttle_an_asked_end_is_asked_once_and_leaves_the_hold_to_its_release` races the releases that ask for the end of a settled hold with its coordinator taking it up: one of them waits for that end, and the hold lasts until it is released. `shuttle_a_moves_end_racing_its_engagement_and_capture_has_one_outcome` races a node applying a recorded move's end, which asks for the end of the move's hold and releases it, against the hold's engagement, the drain reading that publishes the capture freeze and takes the hold up while the operation stays registered, and the move's executor releasing the same hold: the drain reading has exactly one outcome, the exact-instance release takes the hold out of the node's holds once, the relay its gate fenced opens again, and no capture freeze outlives the hold of the move that raised it. `shuttle_a_batch_passing_between_moved_junctions_is_taken_in_before_the_freeze` races a planned move's drain with a batch that leaves one moved junction, passes through the relay the hold leaves open and reaches the next one: whichever of the relay, the second junction's queue and its work holds the batch, the drain sees it, and both junctions freeze only after it was taken in. `shuttle_a_timer_racing_the_freeze_leaves_no_batch_at_a_frozen_junction` lets a timer of the first junction fall due as the drain settles: either the junction sees its freeze and leaves the timer alone, or the drain lifts the freeze until the second junction has taken in what the timer released. `shuttle_a_wait_for_the_end_of_a_hold_registers_before_its_read` holds register-before-read for the wait with which a destination's preparation for the leader waits until a hold a former coordinator left over the same unit has ended. A stopping runtime ends a lease through the same exact-instance release and an interrupted engagement through the same failure that these checks cover; `runtime_shutdown_ends_an_entity_gate_lease_held_past_its_stop` and `runtime_shutdown_ends_an_engagement_still_waiting_for_its_relays` cover that teardown reaches them, and `a_stopped_runtime_refuses_a_new_entity_gate_engagement` that a stopped runtime engages nothing. |
| The end of a processor unit (`src/runtime/processor_branch_handover_tests.rs`, `src/runtime/processor_claim_move_tests.rs`) | Each check runs the production branch or unit loop of a timed window through one change, while a task moves the domain's clock past the window's deadline at any moment of it, and counts the results that the window and whatever goes on from it sent: exactly one. `shuttle_a_result_due_during_the_move_of_its_unit_leaves_once` freezes the window, copies it, ends it with a swap's stop and starts its next owner from the copy. `shuttle_a_result_due_during_a_move_that_rebuilds_the_domain_leaves_once` ends it with a domain's teardown instead, while the move's hold is released. `shuttle_a_result_due_during_a_move_that_is_called_off_leaves_once` releases the hold after the copy and lets the window run on. `shuttle_a_result_due_during_a_replacement_in_place_leaves_once` replaces the window on its node, and `shuttle_a_result_due_as_the_move_of_another_unit_replaces_its_unit_leaves_once` does so while a move that left the window alone keeps it frozen. `shuttle_a_result_due_while_its_domain_is_drained_and_rebuilt_in_place_leaves_once` asks the production drain question for rounds of rest until two agree, then ends the window's branch and its relay side by side and starts their successors. `shuttle_a_result_due_at_rest_leaves_once_from_a_branch_removed_as_its_domain_runs_on` lets the window rest, lets its unit run on and has the unit remove the branch at once, so the removal and the branch's first look at its timers come in either order. `shuttle_a_result_due_while_its_branch_is_released_for_a_partition_move_leaves_once` drains the key in its partition table, marks the branch resting while the unit remains on `RunsOn`, releases it via `hand_off_processor_branch`, and restores the released state on the claimant node, verifying exact-once emission regardless of when the window falls due. `shuttle_a_claim_racing_a_planned_move_sends_the_due_result_once` runs both the holding and claimant processor units over the production unit loop while a claim of a moving key races drain, freeze, capture, departure, and next-owner start alongside the due clock. Without the unit's course and resting misplaced takeover check, the moves can emit a second result or lose one. A removal that cut the branch's deliveries at once would lose it as well. The checks explore random and PCT schedules without a depth-first search, because a branch that waits for a deadline polls the clock's change and the deadline in a random order. |
| Commands that wait for other commands (`crates/interconnect/src/connection/stream_slots/branch_ownership_shuttle_checks.rs`) | Each check lets two nodes ask each other over the production stream slots until every slot they ask on is taken, while whoever has to answer needs a command of its own first. `shuttle_two_owners_publish_to_each_other_while_placements_hold_every_shared_stream` sends the owners' news to their followers, `shuttle_two_owners_claim_keys_from_each_other_while_placements_hold_every_shared_stream` has the two partitions take keys over from each other, each step of which is answered only after such news, and `shuttle_two_processors_claim_keys_from_each_other_while_they_report_activity` sends claims on processor state whose holders wait first for a reingestor that reports activity. `shuttle_two_processors_in_a_row_claim_their_moved_keys_at_the_same_time` puts a full relay between two processors on both nodes: the first processor's holder answers a release only once its last output has room there, and the second processor makes room only once a claim of its own is answered. `shuttle_a_forget_that_older_records_wait_for_passes_the_ones_that_wait_behind_a_release` puts the full relay before a unit of the second processor that [keeps older records back](#records-of-one-key-in-two-partitions), and makes room only once it was asked to forget their keys, while a forget of the first processor waits behind a release. Every request is answered in every schedule. With one group of slots for all of them, for the fourth check with a slot for each release, and for the last one with that forget among the ones only the end of the transition waits for, each check ends with every task waiting, which Shuttle reports as a deadlock. |
| Joint streams (`crates/interconnect/src/connection/joint/shuttle_checks.rs`) | Each check runs the production registry of joint streams and both production ends of each stream, while callers hand requests over and leave in any order. `shuttle_every_caller_that_stays_is_answered_while_others_leave_and_the_connection_is_replaced` keeps two requests unanswered until a third one reached the peer, while the peer stops taking streams on the first connection: every caller that stays gets its own answer. `shuttle_a_bounded_kind_leaves_no_more_requests_unanswered_than_it_allows` holds the peer to one request of a kind that allows one, and passes the turn on whether that request was answered or withdrawn. `shuttle_every_caller_learns_that_its_stream_broke_and_asks_again_on_another` breaks the first connection under waiting callers: each one is answered or learns that it may ask again, and is answered then. `shuttle_a_transport_that_stops_ends_every_callers_wait` stops the transport while the peer holds every answer: every caller is answered or learns of the stop. In all of them each stream ends with its last caller. A request handed to a stream that takes no more would never be answered, which Shuttle reports as a deadlock. |
| A processor unit's commands beside its claimants (`src/runtime/partition_holdings_shuttle_tests.rs`) | `shuttle_a_units_command_waits_behind_two_claimants_at_most` lets claimants ask one unit for steps while another command of the unit asks for its place. In every schedule at most two steps that were still to be taken go before that command, and every claimant is answered. |
| Followers of a parametrizer partition (`src/runtime/parametrizer_partition/followers.rs`, `confirmation.rs`, `follower_round_shuttle_tests.rs`) | `shuttle_late_news_of_rounds_cut_short_never_takes_back_later_news` cuts two rounds of a partition owner's news short once a change has left the owner's node or the pages of a complete table are on their way, and completes two more rounds while what is left of the first two arrives at any point. After each complete round the follower's view equals the owner's table, and nothing that arrives later changes it. `shuttle_a_follower_that_runs_its_first_graphs_is_never_left_behind` lets a follower's node, which ran no graph, begin to run graphs and read the owner's table by itself during two rounds. No round fails, the follower ends with the owner's present table wherever the start falls, and the owner's own look finds out that it runs graphs. `shuttle_a_follower_that_returns_during_a_round_is_never_left_behind` brings a follower that missed a branch back while the owner tells its followers of the next one. Whether that round still passes the follower over or already reaches it, the round that the return alone starts leaves it with the owner's present table. `shuttle_a_former_partition_keeps_a_key_until_a_node_with_its_state_knows_the_new_one` puts the node of a follower that keeps state of a key out of reach at any moment while the owner takes the key over and then places another branch in a round that is cut short. Whenever the former partition may forget the key, that node's view names the key in its new partition, and once the node is back the owner's own look is all the forget still waits for. `shuttle_a_unit_never_goes_by_a_table_older_than_its_question` has two units of such a follower ask about the table while its node comes back and the owner takes two more decisions. The owner's answer or the round of a decision, whichever comes first, brings the follower what it missed. The units may share a question, and each goes on with a table that holds everything the owner had decided when that unit asked. In the last two checks a unit claims a key without a record of it: the key's holder, on the owner's node, offers it as soon as it can. The unit restores its branches on the follower's node right after that, which also reads the table by itself. `shuttle_a_unit_finds_the_key_it_took_from_an_offer_in_its_table` lets the round about the key run to its end, and `shuttle_a_unit_finds_an_offered_key_in_its_table_although_its_round_was_cut_short` ends it once the news has left the owner's node. Whenever that news reaches the follower's node, its table names the key once the owner has answered the unit's question. |
| Reads of a partition's published table (`src/runtime/parametrizer_partition/published_table_shuttle_tests.rs`) | `shuttle_a_read_in_pages_passes_a_lasting_branch_once_while_others_come_and_go` reads the table one branch per page, each page going on after the key where the one before it ended. One reader runs on the owner's node, which shows the owner's own table, and one on a follower. Meanwhile branches on both sides of a lasting one begin, are evicted and expire, and the follower misses one of these decisions and takes the complete table with the next. Every table a node shows is one the owner decided, a walk lists exactly the branches a lookup finds and in the order of their keys, no node goes back to an earlier table, and each reader passes the lasting branch exactly once. |
| A page waiting until its node runs the unit it reads and shows the branch tables it walks (`src/runtime/state_table_read/keys/shuttle_tests.rs`) | `shuttle_a_page_goes_on_once_its_node_shows_the_tables_it_walks` lets a page wait on a node that has its unit from before a move, and shows neither table of the two partitions the page walks. One partition gets its table. The other never does: once the domain's next revision has brought the unit as the move placed it, a further move puts another partition in its place, which then gets one, while the rest of that move's schedule is still to come. The page asks for the tables in vain, because no owner can be reached, so it depends on what its node announces. In whatever order it meets these, it goes on once its node runs the unit and shows both tables, and comes to the branches of both. `shuttle_a_page_lists_nothing_by_a_table_that_may_lack_a_restored_branch` gives the node a table that lacks a branch which a unit there restored. The owner's present table arrives before the page looks, beside it or while it waits. The page never lists the branches by the first table, and always goes on with the second. `shuttle_a_page_never_leaves_out_a_branch_that_moves` reads two pages beside a branch that moves to the page's unit, on the node that the [check of a statement](#state-changes) uses too. If a table of the node told of the branch before, every page comes to the branch and waits for nobody, whatever the node hears of the move. If the node missed even how the branch began, a page leaves it out only as long as the unit has not begun to take it over. From then on a page comes to the branch, or waits until the node has looked for it in both partitions and comes to it then. The move can get any number of steps further each time an owner comes to a question, so the branch also moves between two answers. |
| Entry point branch retirement (`src/runtime/branch_runtime/retirement_shuttle_tests.rs`) | `shuttle_a_lifetime_its_partition_ends_while_a_dispatch_delivers_it_refuses_no_batch` races a parametrizer partition's publication, which ends a key's branch lifetime and creates the key anew, against the production entry point supervisor, the dispatches it starts for the key's rows and the relay's reader. Whichever comes first, no row's acknowledgement fails, and every row reaches the relay once, in order: a dispatch that still delivers the old branch keeps its row and the rows queued behind it, and the supervisor ends the branch only once no dispatch holds it. `shuttle_a_route_drops_a_branch_when_owner_replacement_races_former_removal` races replacing a partition's owner service (and installing the successor owner's empty table) against the former owner publishing a branch removal, proving the parametrizer-wide subscription always wakes the route and ends the branch in every interleaving. |
| Entry point input (`src/runtime/waiting_hand_over_tests.rs`) | `shuttle_no_batch_passes_one_that_waits_in_its_routes_hand` races the relay's reader against the production supervisor and the dispatches it starts for two rows of one branch and one of another, over a relay with one place for each branch. Whenever the reader frees the place, the relay gets the rows in the order of their source, across branches too, each once. `shuttle_an_enforced_stop_ends_a_routes_wait_wherever_it_finds_it` announces an enforced stop while nobody reads the relay: wherever the announcement finds the route, the task that feeds it ends, then the route, and a row is acknowledged exactly when the relay took it. A route that held a row back after the announcement would leave its feeder waiting for good, which Shuttle reports as a deadlock. |
| Entity gate drain (`src/runtime/entity_gate/drain/shuttle_tests.rs`) | `shuttle_an_alteration_drains_a_row_its_branch_takes_in_after_a_flush` and `shuttle_a_planned_move_drains_a_row_its_branch_takes_in_after_a_flush` race the production drain with a supervisor that hands a counted row to its branch task, and with that task's registration for force flushes. Whatever flush the branch answers before it holds the row, another one follows and the drain ends. `shuttle_a_planned_move_drains_a_row_its_guest_keeps_after_a_flush` keeps the row in a WASM guest, where only the count of unflushed guests shows it, beside an emitter that never answers the flush of the engaging hold. `shuttle_a_planned_move_ends_its_drain_with_the_branch_whose_guest_it_waits_for` ends the branch instead of flushing it. The branch leaves the domain's flushes before its guest leaves the count, so only the fall of that count can tell the drain. |
| Emptying of the processors a swap ends (`src/runtime/swap_stops/emptying_shuttle_tests.rs`) | `shuttle_a_processor_is_empty_only_once_it_is_done_with_what_was_queued` lets a junction take two batches from its queue, one after the other, at any point while the swap that ends it waits until it is empty. The wait ends, and by then the junction is done with both batches. A swap that read the junction's work before its queue would miss a batch the junction took in between. `shuttle_a_processor_is_empty_only_once_its_guest_flushed_after_its_last_batch` hands a WASM guest a batch around the flush the swap asks for as it begins. The guest keeps a row of the batch until it flushes, and in every schedule the wait lasts until it has flushed after the batch. `shuttle_a_processor_is_empty_once_the_branch_whose_guest_it_waits_for_has_ended` ends the branch instead. The branch leaves the domain's flushes before its guest leaves the count, so only the fall of that count can end the wait. |
| Interconnect slots and membership (`crates/interconnect/src/connection/stream_slots/shuttle_checks.rs`, `request/shuttle_checks.rs`) | `management_drain_stops_leasing_and_waits_for_every_leased_slot`, `commands_drain_stops_leasing_and_waits_for_every_leased_slot`, `replication_drain_stops_leasing_and_waits_for_every_leased_slot`, `bulk_drain_stops_leasing_and_waits_for_every_leased_slot`, and `relay_drain_stops_leasing_and_waits_for_every_leased_slot` keep partition and subquota reservations isolated, forbid leases after drain starts, and wait for every lease to return. `racing_registrations_lose_no_handler_and_publish_each_name_once` prevents a lost handler registration and duplicate name. `a_membership_change_between_a_callers_check_and_its_wait_is_never_lost` prevents a missed discovery wakeup. `a_member_that_returns_after_a_subscribers_look_is_live_when_it_wakes` requires that whoever subscribed to returning members before it found one gone wakes for its return, and finds it live then. |
| Peer runs (`crates/interconnect/src/connection/relay_owner.rs`, `relay_owner_tests.rs`) | `shuttle_a_wait_for_a_runs_end_is_never_missed_when_its_next_run_binds` and `shuttle_a_wait_for_a_runs_end_is_never_missed_when_membership_retires_its_peer` race a delivery's wait for the end of the receiver run that admitted it against the transport republishing the peer runs twice, as it does: once for another connection to the same run, which wakes the wait without ending it, and once for the run's end, a connection binding the receiver's next run or membership retiring the receiver. The wait registers before it reads the published runs, so the republication that ends its run always wakes it, and it never ends while that run is still bound. `shuttle_a_grants_wait_for_membership_is_never_missed_when_its_sender_is_listed` and `shuttle_a_grants_wait_for_membership_is_never_missed_when_its_owner_ends` race a grant's wait for the membership that lists its sender: against another connection to the same run and then the listing, which is announced with the peer runs, and against the end of the sender's owner, which is not. |
| Shutdown (`src/application/shutdown.rs`) | `shuttle_racing_stop_requests_accept_exactly_one` retains the first stop request. `shuttle_phases_only_advance_and_every_completion_waiter_observes_the_one_outcome` keeps the order of the phases and of terminal teardown's steps, and one completion. `shuttle_what_the_runtime_stop_relies_on_ends_only_after_it_and_every_step_wait_ends` moves terminal teardown through its steps beside a task that waits for the signal that ends what the runtime's stop relies on and one that waits for the end of each step: the signal is never observed before the runtime's step has ended, and no wait for a step misses its end. |
| Brokered emitter confirmation window (`crates/connector/src/confirmation_window_shuttle_tests.rs`) | Each check hands records to the production `ConfirmationWindow` while broker tasks answer them concurrently through channels of their own, each recording when its answer could be read, and the check notes which answers were given before the publish began to end. `shuttle_a_failure_settles_every_answer_its_broker_gave_before_it` ends the publish with the driver's failure: every record whose answer was given before it is delivered or rejected as answered, and a failed answer leaves its record unresolved. `shuttle_answers_racing_a_full_window_settle_each_record_exactly_once` hands five records through a window of two whose answers arrive in any order: the window holds fewer than two answers after each hand-over, and every record is settled exactly once as its answer says. `shuttle_an_expired_oldest_settles_the_answers_given_before_it` lets a check-triggered timeout expire the publish's deadlines at any point among the answers, which a Shuttle timeout does before it polls the answer: a missed deadline still settles every answer given before it, the oldest's own included. `shuttle_a_failed_oldest_answer_settles_the_younger_answers_given_before_it` ends the publish with the oldest's failed answer and still settles a younger answer given before the end. `shuttle_driver_backpressure_settles_below_max_in_flight` hands five records through MAX eight with a driver capacity of two, requests the oldest answer on demand as that capacity fills, and checks exact complete settlement and the driver-capacity bound while broker answers race those waits. `shuttle_a_give_up_settles_every_answer_its_driver_gives` ends the publish with the driver's failure through `fail_once_given_up`, with no deadline passing, while each broker task answers before or after the give-up: every record is settled exactly once as its answer says, and both confirmed records are delivered. `shuttle_an_expired_give_up_settles_the_answers_given_before_it` lets a check-triggered timeout expire the give-up's bound at any point among the answers: every answer given before the give-up began is still settled, and none twice. |
| Kafka producer retention (`crates/connectors/kafka/src/topic/delivery_shuttle_tests.rs`) | `shuttle_the_count_holds_every_record_until_its_report_is_served` hands three records to a task that serves their delivery reports as librdkafka's polling thread does, counting after each hand-over: no count exceeds the records handed over or misses a record whose report was not yet being served, and the count returns to zero once every report was served. `shuttle_a_publish_that_reads_a_report_finds_its_record_no_longer_retained` serves a confirmed record's report while the publish awaits it: a publish that reads the report never finds the record still counted. `shuttle_a_finish_waits_for_the_last_report_and_no_longer` starts a finish's wait before, while or after a task serves the reports of three records: the wait ends, and only once every report was being served and the count is zero. `shuttle_a_finish_after_one_that_stopped_waiting_is_woken_by_the_last_report` drops a wait it polled once before it starts the next, which still ends with the last report. |
| Kafka control turn and read holds (`crates/connectors/kafka/src/topic/ingestor_control_shuttle_tests.rs`; `crates/connectors/kafka/src/topic/ingestor_control.rs`, `ingestor_allowance.rs`) | `shuttle_a_cancelled_read_leaves_its_rebalance_ordered_before_the_next_read` drops a read while a worker applies the rebalance it took: the next read waits for that native change and submits no second one. `shuttle_a_hold_or_read_stopped_anywhere_leaves_the_next_read_no_paused_partition` lets the host stop a hold, a read and a second hold at any point while the group moves one partition away and returns it beside another: a hold polls its consumer only while every assigned partition is paused, and the read after the last hold finds none paused. `shuttle_a_hold_pauses_anew_after_a_rebalance_whose_failure_nobody_saw` adds a driver that refuses the pause of the last assignment, which a stopped hold does not see: the next hold pauses again before it polls. `shuttle_a_hold_pauses_anew_after_an_acknowledgement_ended_a_failed_rebalance` finishes that rebalance on behalf of an acknowledgement between the holds, and the next hold still pauses again. The fake driver keeps a partition paused through its revocation, as librdkafka does; the broker, the native calls and the wakes are outside the claim. |
| MQTT read cancellation (`crates/connectors/mqtt/src/topic/ingestor_shuttle_tests.rs`; `crates/connectors/mqtt/src/topic/ingestor.rs`) | `shuttle_a_cancelled_read_hands_over_every_publish_the_broker_delivered` lets the host cancel an MQTT read at any point while a broker task delivers two publishes, or three that fill the batch, into the connection through the ingestor's publish seam, which retains the reply of an interrupted wait for the next read. Every publish the broker delivered reaches the host exactly once and in order, from the read or from the connection's next read, and a batch that is not full ends only because the host cancelled it. `shuttle_a_read_whose_batch_timeout_races_the_cancellation_hands_over_every_publish` also lets a clock expire the batch timeout at any point: every publish still reaches the host exactly once. The first check fails under a gathering that ignores the host's cancellation until its batch timeout passes. |
| MQTT ingestor connection (`crates/connectors/mqtt/src/topic/ingestor/driver_shuttle_tests.rs`; `crates/connectors/mqtt/src/topic/ingestor/driver.rs`) | The fake event loop supplies an ordered stream and writes requested acknowledgements. `shuttle_an_acknowledgement_returns_once_the_loop_wrote_every_acknowledgement_it_requested` confirms all writes. `shuttle_an_acknowledgement_stays_writable_while_reads_are_paused` holds a later publish in the fake broker stream, writes the first acknowledgement and reads the remaining publishes in order. `shuttle_a_cancelled_demand_reuses_its_reply` withdraws then resumes interest while a publish arrives. `shuttle_admitted_publishes_keep_order_while_the_first_acknowledgement_is_written` verifies stream order, and `shuttle_an_acknowledgement_whose_connection_ends_fails_with_the_loss` checks the typed connection failure or confirms a completed write. `shuttle_a_cancelled_discard_preserves_acknowledgement_and_batch_order` requires acknowledgements in order and a single size outcome across cancellation. The grant and refusal checks read publishes that precede the subscription answer. |
| SQS receive cancellation (`crates/connectors/sqs/src/queue/ingestor_shuttle_tests.rs`; `crates/connectors/sqs/src/queue/ingestor.rs`) | `shuttle_a_cancelled_read_hands_over_every_message_its_receives_took` lets the host cancel an SQS read at any point while a service task answers its receives through the ingestor's receive seam: a receive that brings a message, or one that brings nothing and a second that brings a message. Every message the service took off the queue for a receive reaches the host, and a cancelled read sends at most the one receive it had already decided to send. `shuttle_a_cancelled_read_waits_for_an_unanswered_receive_only_until_its_budget` lets a service take the read's receive and never answer it while the host cancels the read and a clock expires its deadlines at any point: the read ends only after the host cancelled it, with the typed unanswered-receive failure, or interrupted before it sent a receive. The first check fails under a read that abandons the receive it has in flight when the host cancels it. |
| TLS trust shared by a client's connections (`crates/connector/src/tls/replacement_ca/shuttle_tests.rs`; `crates/connector/src/tls/replacement_ca.rs`) | `shuttle_connections_opening_at_once_never_share_the_trust_of_another_reading` opens two connections at once of one TLS client that reads its host's trust store for each of them, one that read the store before it changed and one after, at any point of their readings' publication. Whichever finding is published pairs a configuration with the anchors it was made from, each connection keeps a configuration of its own reading, and a later connection that reads the store as it is now shares only a configuration of those anchors. The publication is one complete immutable value that a connection compares with its own reading, so a finding that loses the race costs the next connection one more configuration and never another store's trust. Reading the store, rustls and the handshake are outside the claim; the owner tests replace a child process's real trust store between connections. |
| Redis command pool minimum (`crates/connectors/redis/src/pubsub/pool_minimum/shuttle_tests.rs`; `crates/connectors/redis/src/pubsub/pool_minimum.rs`) | `shuttle_a_connection_closing_while_the_keeper_reads_its_pool_is_restored` closes one of a pool's connections and signals its keeper at any point while the production keeper reads the pool, decides and waits; `shuttle_connections_closing_together_are_all_restored` closes two of three at once, one of them possibly while a restoration is in progress. The keeper registers for the closure signal before it reads the pool, so a closure after its reading wakes the wait that follows, and the pool returns to its minimum after the last closure in every schedule; a closure the keeper slept through leaves the check waiting forever, which fails it. The scripted pool stands in for `bb8`, whose checkouts and accounting are outside the claim; the Redis owner tests run the keeper against a counting Redis stand-in. |
| Dropping an emitter (`src/runtime/emitter_task/drop_tests.rs`) | `shuttle_a_drop_racing_a_batch_the_emitter_prepares_accounts_for_each_record_once` races a client emitter's drop and the release of a full data path against a batch whose source filter waits for that data path, on its way through the route into the emitter's buffer and a publish that waits for a consumer. Wherever the drop finds the batch, it counts each record once, the source hears each record done, a second consumer's share of it stays that consumer's to answer, and no program is left waiting for a permit. |
| Stopping behind a retry or `REQUIRED WAIT` (`src/runtime/emitter_task/stopping_tests.rs`) | `shuttle_a_stop_rests_with_everything_behind_a_retry_that_began_in_its_drain` begins a stop while a publish waits for a consumer nobody attached and more batches wait behind it in a relay with little room: the publish turns into a retry at any point of the drain, and the drain rests only once the emitter holds every record and nothing is in motion. `shuttle_a_stop_cuts_exactly_the_records_a_returning_destination_did_not_take` attaches a consumer at any point of that drain and of the teardown after it, and `shuttle_a_save_cuts_exactly_the_records_a_returning_destination_did_not_take` does the same around a node's save: every record is either delivered or listed as cut, never both and never neither. `shuttle_a_stop_rests_with_nothing_in_motion_when_required_state_arrives_during_its_drain` races the arrival of required materialized state against a stop draining a `REQUIRED WAIT` emitter and the teardown after it: the stop always ends, never rests with a batch still in motion (releasing and delivering every waiting batch before resting whenever state arrived before the confirming read), and every record is either delivered or listed as cut, never both. |
| Emitter batch payloads (`src/runtime/emitter_record_writes_shuttle_tests.rs`) | `shuttle_a_retried_payload_acknowledges_each_fanned_in_member_once_after_every_emitter` and `shuttle_a_sibling_failure_resolves_each_fanned_in_member_once_despite_a_retry` fan two ingestor messages out to a batching emitter and a sibling: each ingestor acknowledgement completes once, successfully only after both emitters confirmed it, and the retry writes the retained payload's first bytes and hands the connector its envelope unchanged. `shuttle_a_cancelled_attempt_leaves_each_member_to_resolve_once` cuts an attempt short at any point and requires the next one to write only unanswered payloads and deliver each rejected member's message error once. `shuttle_a_drain_never_finds_the_emitter_empty_while_a_member_is_retained` races a drain's reads against a stalled write and the force flush that repeats it. `shuttle_a_stop_never_leaves_out_a_member_its_source_was_not_answered_for` races a stop's reads of both counts against the answers that resolve a batch one member at a time: each member the count leaves out has been answered, and the emitter never reads as holding nothing before it lets the batch go. |
| Emitter row writes (`src/runtime/emitter_row_writes_shuttle_tests.rs`; `src/runtime/emitter_row_writes.rs`) | `shuttle_an_attempt_cut_short_leaves_every_row_to_be_written_once` lets a stop deadline cut an attempt before, while or after a destination task takes a write, and runs the next attempt to its end. The destination takes each key once, so it holds every row once only if the write that was cut goes out again under its own key with its own rows; a repeated key with other rows fails the check. Each source acknowledgement completes only after the destination holds its row. The destination is a model: which stores recognize a repeated request, and for how long, is outside the claim. |
| Client ingestors (`src/runtime/client_ingestor_shuttle_tests.rs`) | `shuttle_a_batch_racing_a_quiesce_is_either_counted_by_its_drain_or_refused_undispatched` races the admission fence against an engagement and its drain: no batch is dispatched after the drain concluded. `shuttle_a_batch_racing_the_stop_is_either_counted_by_its_drain_or_refused_undispatched` races it against a domain stop's intake engagement, under a `BUFFER` mode the stop does not consult, and the stop's drain: a batch is either counted, so the drain waits for it, or refused with its root resolved, none is retained, and a stop called off admits batches again. `shuttle_a_closing_producer_answers_every_admitted_batch_once_before_its_release` and `shuttle_an_ending_endpoint_answers_every_batch_once_and_ends_its_producer_last` race a close or an endpoint end against the worker's admission reports and the batches' acknowledgements: every batch is answered exactly once, a close answers each with its real outcome before the release, and an end reports no admitted batch as not admitted and comes last. `shuttle_a_detach_racing_a_clearance_admits_only_a_cleared_batch_and_returns_its_slot` races a forwarded producer's detach against the clearance of its batch while a local producer waits for the window's one slot: the forwarded batch reaches the worker only after its clearance was recorded, and the local batch is admitted whichever comes first, so no slot leaks. `shuttle_an_end_racing_clearances_reports_a_batch_not_admitted_exactly_when_the_worker_never_took_it` races an endpoint end against the clearance of two batches while the worker holds the first without reporting it: each batch is answered once, not admitted exactly when the worker never took it, whether it was still being cleared or cleared and waiting for the worker, and of unknown outcome when it did. `shuttle_a_stop_counts_an_admitted_batch_until_its_rows_are_in_the_graph` runs the production admission of one batch, from its validation to the ingestor's route, while a stop holds the domain's intake and reads the node until nothing is in motion there: by then the rows of a batch it let in have entered the graph, and no row of a refused one ever does. `shuttle_an_enforced_stop_answers_every_batch_a_worker_has_once_and_leaves_none_in_hand` runs the worker with two batches of one producer and a route that has no room, so nothing but the unit's cut ends the way of an admitted batch into the graph, while the teardown of an enforced stop ends the unit: every batch is answered exactly once, none as completed, none stays counted, and no row enters the graph afterwards. |
| Endpoint requests and a stop (`src/runtime/ingestors/endpoint_shuttle_tests.rs`) | `shuttle_a_stop_counts_a_request_let_in_before_it_until_its_row_is_in_the_graph` sends one request through the published route of a composed HTTP endpoint ingestor, in each mode, while a stop holds the domain's intake and reads the node until nothing is in motion there: by then the row of a request it let in has entered the graph, and a request that is refused leaves none. The route withholds the row's acknowledgement throughout, so a request that stayed counted until its acknowledgement would keep the stop from coming to rest. `shuttle_a_stop_counts_a_replayed_request_until_its_row_is_in_the_graph` does the same for a request a pause kept, which the ingestor replays while the stop arrives. `shuttle_an_enforced_stop_answers_a_request_in_hand_and_lets_none_of_it_in_afterwards` and `shuttle_an_enforced_stop_answers_a_replayed_request_and_lets_none_of_it_in_afterwards` send the same requests to an ingestor whose route has no room and run the teardown of an enforced stop at any point: the sender hears that the outcome is unknown or that nothing took the request in, the request no longer counts, and no row of it enters the graph afterwards. |
| An enforced stop and a unit's source (`src/runtime/ingestors/enforced_stop_shuttle_tests.rs`; `src/runtime/ingestors/connector.rs`, `src/runtime/ingestor_start.rs`) | `shuttle_an_enforced_stop_ends_a_composed_unit_with_a_payload_it_read` composes a unit through the production path, under an acknowledged and an unacknowledged mode, hands it one payload while its route has no room, and runs the teardown of an enforced stop at any point. Nothing but the unit's cut ends the payload's wait, so the teardown would never return without it. The unit closes its connector once, the payload no longer counts, and no row of it enters the graph afterwards. `shuttle_an_enforced_stop_ends_a_composed_unit_with_a_payload_a_pause_retained` does the same for a payload a pause retained, which the unit replays while the stop arrives. |
| Rust client submission slots (`crates/client-core/src/producer/slots_shuttle_tests.rs`) | `shuttle_a_wait_racing_its_resolution_takes_the_outcome_once_and_returns_the_credit`, `shuttle_a_cancelled_wait_loses_neither_the_outcome_nor_the_credit`, and `shuttle_a_release_racing_its_resolution_returns_the_credit_exactly_once` race a submission's resolution against the application's wait, an aborted wait followed by a new one, and a release: the outcome is taken at most once, a cancelled wait leaves it retrievable, and the credit comes back exactly once. |
| Rust client attachment recovery (`crates/client-core/src/producer.rs`, `consumer.rs`) | `shuttle_close_fences_a_producer_restore_started_on_the_same_exchange` and `shuttle_close_fences_a_consumer_restore_started_on_the_same_exchange` race close against beginning restoration. `shuttle_close_fences_a_producer_restore_interrupted_by_another_loss` and `shuttle_close_fences_a_consumer_restore_interrupted_by_another_loss` race close against another loss while restoring. Each check uses the production lifecycle owner and requires the final phase to remain closed, with subsequent restoration refused. `shuttle_a_reply_racing_the_end_of_its_exchange_reports_the_gap_once` races a consumer's reply against the end of its exchange: the interruption is reported once, whichever observes the end first. `shuttle_a_read_parked_while_its_consumer_closes_does_not_outlive_the_close` races a read that parks for delivery against the close: the read ends with the close. `shuttle_a_submission_racing_its_producers_end_observes_the_end` races a submission's wait against its producer's end, and `shuttle_a_reader_racing_a_reported_gap_takes_it_without_another_change` (`subscriptions.rs`) races the application's next read against a subscription event the follower reports: each waiter subscribes before it reads, so neither waits for a later change. |
| Rust client unsent batches (`crates/client-core/src/producer.rs`, `producer/unsent_shuttle_tests.rs`) | `shuttle_a_batch_racing_the_loss_of_its_session_follows_its_producer` races two submissions against the loss of their session and the restoration of their producer on another exchange. Losing a session takes fewer steps than sending a batch, so each schedule chooses how many frames the first server reads before the loss; it also chooses whether that server admits every batch or refuses the first one because the ingestor moves away or because the producer is ending. Each batch ends completed, having entered the graph of one server once, or of unknown outcome, having been sent on the lost exchange and never on the new one: no batch is reported not admitted while its producer goes on. `shuttle_a_close_racing_the_restoration_ends_the_unsent_batch` races the application's close against the same loss, starting it before the loss, after it, during the restoration or after that: the batch always ends, and neither server admitted one that is reported not admitted. A sleep passes at once in the model, so the model takes the producer through its restoration itself, under the client's reconnect lock. The owner tests in `tests/producers.rs` and `tests/session/unsent_batches.rs` cover the recovery a waiting batch starts, the order in which a new session restores, and a restoration whose caller stopped waiting for it. |
| Rust client exchange ending (`crates/client-core/src/exchange.rs`, `exchange/shuttle_tests.rs`) | `shuttle_a_closed_request_registry_ends_its_silent_reader` races the production frame reader and a subscription event waiter against closing the request registry. The open registry alone owns its closure sender. Its reader registers once before waiting for frames, so closure before registration or during a silent transport wait ends the reader and wakes the event waiter without a transport frame. The reader finishes routing before ending that exact generation. No request-registry lookup is added per row or frame; the observer lives with the reader. |
| Rust client domain clock restoration (`crates/client-core/src/domain_clock.rs`) | `shuttle_a_detach_racing_a_restoration_leaves_no_attachment_of_its_clock` races a detach of an interrupted clock against the production restoration decision, with a modeled session that serves both in the order it receives them and applies each reply through the production owner: once the detach is answered the session holds no attachment of the clock and the client does not follow it, whether the restoration attached first, waited for the detach, or found the clock released. `shuttle_a_reader_racing_the_end_of_its_session_reads_the_interruption_before_restoring` races the end of the session holding an attachment against the production decision of a reader waiting for clock events, which registers for the next change and then decides under one lock between an unread event, a restoration and a wait: the reader reads the interruption, found unread or after the end woke it, and never decides to restore the clock while the interruption is unread. It fails under a decision that reads the unread events and the clocks awaiting restoration under two acquisitions, which lets the end land between them. |
| Rust client subscription restoration (`crates/client-core/src/subscriptions.rs`) | `shuttle_a_restoration_ended_for_good_racing_a_deletion_releases_the_name` races the application's deletion of a subscription against the production owner ending its restoration for good, as the restoration follower does when the server refuses it because its relay is gone or was redefined: whichever lands first, the deletion never asks the server about a subscription nothing opened, the deleted subscription leaves no event for the application, and its name opens again once the deletion completes. |
| What a branch has in motion (`src/runtime/branch_work/shuttle_tests.rs`, `src/runtime/parametrizer_partition/{shuttle_tests,reader_notices_shuttle_tests,expiry/shuttle_tests}.rs`) | `shuttle_a_draining_branch_is_found_finished_once_its_last_message_ends` races the decision to drain a branch against the end of its last messages: whoever looks for finished branches is woken and finds this one whenever nothing of it is in motion any more, and never while something is. `shuttle_a_part_that_waits_for_its_branch_hears_the_next_decision` races a part's wait for its branch against the partition's decision: the wait registers before it reads, so it always ends. `shuttle_a_row_from_another_node_is_counted_until_that_node_has_its_answer` races a consumer that answers a row and lets it go against the task that reports the answer to the row's sender: the branch is idle only once the report is through. `shuttle_an_expiry_scan_racing_a_new_message_never_removes_a_branch_that_took_it` runs the owner's production rounds over two nodes' counts against an entry point's next message: the branch is kept while it holds the message, or the message is refused and waits for the key's next branch. The second node follows the owner in one half of the runs, and in the other it only answers the owner's questions. `shuttle_an_expiry_scan_racing_a_late_answer_counts_the_ttl_from_the_answer` races them against the answer an upstream branch waits for: the branch stays, and its idle time counts from the answer. `shuttle_a_draining_branch_delivers_the_output_it_made_and_makes_no_more` races them against a generator: nothing starts once the branch drains, and the branch is removed only after what it had made was delivered. `shuttle_a_record_that_waits_for_a_draining_branch_hears_what_ends_its_wait` races the wait of a record for a draining branch against each event that ends it: the removal of the branch, the return of the node's table to the owner and the installation of the partition's next owner. `shuttle_nodes_with_sessions_hear_of_every_ended_branch_once_and_after_the_followers` races the owner's task for these nodes against an eviction, a drain and a removal: it hears of each once, and never before a follower has. `shuttle_a_unit_that_misses_its_branch_in_the_list_learns_how_it_ended` races a unit that keeps looking at the list of its partition against the list of the next owner, which goes on from an older copy: the first look that finds that list also finds, in the count of a branch the list lacks, that the branch was lost. |
| Partition transitions of a parametrizer (`src/runtime/parametrizer_partition/transition_shuttle_tests.rs`) | `shuttle_a_partition_leaving_its_transition_never_refuses_a_late_claimant` races a partition owner that the retired count keeps, as it leaves the transition, against a claimant that locates a key, reads the catalog, releases and forgets. `shuttle_a_partition_set_aside_by_a_retirement_never_refuses_a_late_claimant` races the same claimant against a partition the retired count drops, whose service moves from the installed ones to those set aside. Every step finds the partition and hears that it holds nothing, wherever the end lands, and no step drains or removes a branch the partition keeps. `shuttle_a_claim_never_takes_the_branch_an_older_record_got` races an older record of an inherited key against a claimant that takes the key over from the record's partition and repeats its forget: the record is refused while the key waits to be forgotten, and the branch it gets otherwise is neither given away nor forgotten. `shuttle_a_key_taken_over_around_a_pause_is_in_one_of_the_two_copies` races the maintenance of a partition, which has one key to take over and still owes the forget of another since before it restarted, against a pause and the copies of both partitions. The former partition is copied beside the takeover and once more after it: each time its copy and the new partition's have both keys between them, and after the resume each key is in its new partition alone. `shuttle_a_key_demanded_around_a_pause_is_in_one_of_the_two_copies` does the same with a record that asks for the key. |
| Completion of a parametrizer partition's final forget (`src/runtime/parametrizer_partition/transition_shuttle_tests.rs`) | `shuttle_a_finished_partition_forget_is_seen_and_another_can_start` races the worker's completion with maintenance's watch of that completion. The domain capture withholds the remote request, so the check exercises the production worker slot and signal without simulating a peer: each completed worker is taken once, and a second key can start after the first. The public no-replica failover scenario checks progress while a real holder confirmation waits. |
| Branches that change their partition (`src/runtime/parametrizer_partition/moving_branches_shuttle_tests.rs`) | A node follows both partitions a branch moves between, and one of its units looks for the branch meanwhile. No check ever has the unit find that the branch ended while its next partition has it, wherever the news, the answers of the owners and the looks fall. Once that partition ends the branch, the unit finds that out as well. In `shuttle_a_look_that_a_move_interrupts_never_takes_the_branch_for_ended` the node hears every step. The look reads the views of nine partitions, the branch's next one first and its former one last, so the takeover and the forget can both fall into one look. In the other two checks the schedule picks for each step of the move whether the node hears of it, gets the owner's complete table instead, or misses it. `shuttle_a_node_that_misses_news_of_a_move_never_takes_the_branch_for_ended` begins with a node that knows the branch. In `shuttle_a_unit_that_asks_during_a_move_never_takes_the_branch_for_ended` the node missed even how the branch began, and the unit holds what a copy kept of it. There the branch moves between any two of the answers the unit waits for. The checks of a state change and of a state read, `shuttle_a_statement_never_passes_over_a_branch_its_unit_takes_over` and `shuttle_a_page_never_leaves_out_a_branch_that_moves`, use the same node, and there the unit of the branch's next partition also takes the branch over. |
| A key's claim beside a WASM reset (`src/runtime/processor_partition_moves_shuttle_tests.rs`, `src/runtime/partition_claims_shuttle_tests.rs`; `src/runtime/processor_partition_moves.rs`, `src/runtime/partition_claims.rs`) | `shuttle_a_claimed_branchs_build_gives_way_to_a_reset_and_is_asked_for_again` lets a reset that covers a claimed key begin and end at any moment while the key's branch is built on a task of its own: whether the build ends before the reset, gives way to it or starts after it, the claim is not lost and the key's input runs once. `shuttle_a_release_refused_during_a_reset_is_answered_once_the_reset_let_go` asks the key's holder for a release at any moment around the end of a reset that replaces the key's guest there: a refused claimant always hears of the publication that ends the refusal, and gets its answer. `shuttle_a_claim_step_waits_for_its_own_node_to_apply_a_reset` races a step that found guest state of a newer lifetime with the claimant's node, which publishes that lifetime and then installs its revision: whenever either comes, the step is taken again, and the state goes on in the lifetime the reset began. `shuttle_state_from_before_a_reset_never_goes_on_in_the_lifetime_the_reset_begins` races the check of state from before a reset with the same node: the state goes on in the lifetime the reset ends, or not at all. The unit waits for the end of the reset's gate with the wait that `shuttle_a_wait_for_the_end_of_a_hold_registers_before_its_read` covers. What the unit keeps meanwhile, and in which order it goes on, is the subject of the Bolero target `wasm-reset-backlog`: it runs any sequence of resets, claims and input of two keys through the unit's backlog. |
| Records of one key in several partitions while its branch moves (`src/runtime/parametrizer_partition/takeover_questions.rs`, `takeover_questions_shuttle_tests.rs`) | `shuttle_an_older_record_gets_its_branch_whatever_becomes_of_the_claim_of_its_key` races two older records of a key, which still reach the partition the key left, against the claim that a new record asked for and against the maintenance of the new partition. The entry points of the new record and of one older record can stop at any moment, also just when the branch was given away and nobody has it yet. The other older record gets its branch in every schedule, each partition goes on with a branch of its own, one of them the one the key had, and nothing is left to move. `shuttle_a_branch_goes_on_in_one_partition_although_two_ask_for_it` has two new partitions ask for one branch at once, of which one can stop: the branch goes on in exactly one partition, and the other begins its own. `shuttle_a_statement_recovers_a_released_branch_racing_takeover_passes_and_claims` races `confirm_given_branches` on a replacement inherited-partition owner against maintenance catalog passes (`reconcile_claim_catalogs`), concurrent `answer_key_takeover` requests arriving while `claims` is busy, and a planned-move capture hold, verifying that `InheritedCatalogDemand` never loses a wakeup and the statement finishes with the moved branch present in the replacement owner's confirmed table without a periodic tick. The maintenance looks for keys once at some moment and then only when it is asked, with no tick to help out, so a lost wake-up would have a record or statement ask for ever, which Shuttle reports as a schedule beyond its step limit. The partitions of these models have no replicas. The unit test `an_older_record_waits_for_no_replica_and_begins_a_branch_of_its_own` shows that an older record does not wait for one, and the owner tests in `takeover_questions_tests.rs` and `state_change/tables_tests.rs` cover takeover demands under busy `claims` and capture holds, the zero-RPC fast path when no branch is orphaned, sibling-partition non-blocking, cancellation leaving `SHOW ... STATE` unblocked, and mid-statement owner replacement. |
| Settled claims and confirmed forgets of moved keys (`src/runtime/processor_partition_moves_shuttle_tests.rs`, `src/runtime/relay_forget_shuttle_tests.rs`, `src/runtime/relay_claim_shuttle_tests.rs`) | `shuttle_a_claimed_keys_input_and_forget_follow_a_stored_lifecycle_that_names_it` races two claims against the saves they wait for: a claimed key's input runs, and its holder is asked to forget the key, only once a stored lifecycle of the claimant names it. `shuttle_a_forget_is_confirmed_only_once_the_stored_lifecycle_no_longer_names_its_key` races two requests to forget two keys, one of which both requests name, against the saves they wait for and the holder's own snapshot: both requests are confirmed, neither while the stored lifecycle names one of its keys, and a key stays in the published holdings for as long as the stored lifecycle names it. `shuttle_a_materialized_holder_confirms_a_forget_only_once_the_stored_rows_lack_its_row` holds a relay's rows and its checkpoint writer, which saves when it is asked and on its interval, to the same. `shuttle_a_planned_move_captures_no_row_whose_forget_its_materialized_holder_confirms` races a forget of several rows with a planned move of the holding relay unit: the captured rows lack every row of a confirmed forget and hold every row of a refused one, nothing changes them while the move holds the unit, and a refused forget is taken once the move is given up. `shuttle_a_planned_move_captures_every_row_whose_forget_its_materialized_claimant_asks_for` races the claims of two rows with a planned move of the claiming relay unit: the captured rows hold every row the former unit no longer has, and once the move is completed or given up, the unit that runs has every row and the former unit none. `shuttle_an_older_record_waits_until_its_keys_branch_is_stored_where_it_went` runs both units of a key whose branch moved to a topic's new partition, while an older record of the key reaches the former unit and a newer one the new unit. At every moment one of the two stored lifecycles names the branch, the older record runs only once the new unit's does and the former unit no longer has the branch, and both records run. `shuttle_an_older_record_goes_on_once_the_branch_it_waits_for_ended` races the older record against the new partition's decision to end that branch: the record runs after the decision, and always runs. `shuttle_an_older_record_goes_back_once_its_unit_was_taken_from_the_node` races the older record against the swap that ends the former unit after the cluster took it from its node: the record always goes back to its source, and the branch stays in the unit. `shuttle_a_fetch_stops_when_its_holder_moves_or_its_unit_ends` races an in-flight checkpoint fetch's revision watcher against a schedule change moving the holder and cancellation of the claimant's moves, verifying that either event ends the wait without deadlock. |
| Waits of claim steps (`src/runtime/partition_claims_shuttle_tests.rs`, `src/runtime/partition_claims.rs`, `src/runtime/lost_owners.rs`) | `shuttle_a_claim_step_waits_for_the_revision_that_ends_its_failure` installs the revision that a failed step waits for at any point before, during or after the attempt: the step is taken again and succeeds. `shuttle_a_claim_step_ends_once_no_node_can_own_the_unit_it_needs` lets every node stop after the owner of the asked unit has left. The leader's last plan, which finds no node for the unit, and the news that no other node takes units over reach the step in any order, and the step ends. A step that slept through either would wait for ever, which fails the check. A model has no network, so the owner tests cover an owner that leaves while the plan still names it. |
| Rows that move between a materialized relay's units (`src/runtime/relay_state_task_tests.rs`, `src/runtime/materialized_partition_moves.rs`) | `shuttle_a_row_taken_over_around_a_pause_is_in_one_of_the_two_copies` runs the state tasks of two units, of which one takes two rows over from the other, one of them for a record, against a pause and the copies of both units. The former unit is copied beside the takeovers and once more after the demanded row moved: each time its copy and the new unit's have both rows between them, and after the resume the new unit alone holds both. `shuttle_a_claimed_row_is_forgotten_whenever_its_node_stores_it` races a node that stores revision after revision and offers each to the replicas, the claimed row in the last one, against the unit that installs the row and then waits: the unit goes on in every order and has the row's holder forget it. |
| Relay branch following (`src/runtime/relay_branch_following_shuttle_tests.rs`, `src/runtime/relay_state_task_tests.rs`) | `shuttle_an_observer_reads_every_table_publication_whole_and_never_an_older_one` races a parametrizer partition's publications, which create a branch, remove one and create it again, against an observer that reads the node's table throughout: every read is a table the owner published whole and never older than one the observer read before. `shuttle_a_relay_keeps_no_part_or_channel_of_a_branch_its_partition_removed` races the publication of a branch's removal against a batch of that branch on its way into the relay: the batch reaches the relay's reader and is acknowledged whichever comes first, and once nothing of it is left, the node keeps no part of the branch, and the channel to the relay's owner has ended with it. `shuttle_a_materialized_relay_keeps_no_row_of_a_branch_its_partition_removed` races the same removal against a materialized relay unit's write of the branch's row: once the unit has followed the removal it holds no row of the branch. `shuttle_a_kept_row_is_never_found_beside_a_table_that_lacks_its_branch` has a materialized relay unit keep the row of a branch that its node's table does not name and that it cannot ask the owner about: whoever finds the row finds that the node lists no branches by its table, until the owner's next table settles it and names the branch. `shuttle_a_materialized_relay_deletes_no_row_by_a_list_it_read_before_its_owner_answered` races a unit's comparison of its rows against the answer of the table's owner, which brings a table that names a branch the one before lacked: the unit keeps the branch's row, whichever of the two tables it read. |
| Moving parametrizer partition (`src/runtime/parametrizer_partition/planned_move.rs`, `planned_move_shuttle_tests.rs`) | `shuttle_a_branch_placed_during_a_committed_move_is_known_to_the_next_owner` races the places of two entry points, each for a new key, against the production copy and installation of a planned move, on a source and a destination node. The first races the copy. The second starts after it, and the schedule is installed once an owner answered it, while it begins to watch the move, asks again or waits: whichever owner answers, the partition's next owner knows both branches, and a place that met the resting owner is woken by the installed schedule alone, before the hold ends. `shuttle_a_branch_placed_while_a_move_is_given_up_is_known_to_the_owner_that_stays` races the same two places against the copy and the release of the hold: the owner changes nothing while the move holds the copy, the owner that stays knows both branches, and a waiter no release wakes is a deadlock. `shuttle_a_branch_placed_during_a_partition_count_switch_is_known_to_the_next_owner` and `shuttle_a_branch_placed_while_a_partition_count_switch_is_rolled_back_is_known_to_the_former_owner` race two places on a late-switching node against building a partition's next-epoch owner (`has_successor = true`) and either switching the late node to the next epoch or rolling back via `restore_parametrizer_partition_services`: every placed branch is known to the next owner after a switch and to the restored former owner after a rollback. Neither sends anything between nodes; the owner tests connect a second node. |
| Handoff releases of a followed node (`src/runtime/handoff_releases.rs`, `handoff_releases_shuttle_tests.rs`) | `shuttle_a_release_reaches_a_waiter_that_joined_while_another_left` lets one waiter leave the node it follows, before the node's first answer or after it, while another joins, and then releases a hold: the later waiter learns of exactly that release, whether it joined the follower that was about to leave or started one of its own. `shuttle_a_release_reaches_a_waiter_through_a_node_that_follows_for_it` puts a node between the two, which follows the other one for the waiter and stops once it has answered, unless the next question is there by then: the waiter also learns of a release that happened while nobody followed that node. Each follower asks the next node directly; the owner tests carry the questions between two and three nodes and restart the asked one. |
| Partition services that a schedule installs or puts back (`src/runtime/parametrizer_partition/install.rs`, `install_shuttle_tests.rs`) | `shuttle_a_service_put_back_by_a_failed_schedule_is_found_all_along` races a look for the service of a partition epoch against the rollback of a schedule that had begun the next epoch and set that service aside. The service is back in its place before it leaves the one it was set aside in, and a look that finds it in neither looks at the first place once more, so neither a question nor the partition's maintenance ever takes the partition for gone. `shuttle_a_key_that_a_schedule_brings_back_is_forgotten_whenever_its_partition_looks` races the looks of a partition for the keys it has yet to take over against a schedule that gives its former partition to this node, where an older copy of the registry still names a key the partition took over long ago. A look can hear from the former partition as the other node ran it and find nothing. The first look after the schedule finds the key all the same and has it forgotten there once more, because a look notes what its node heard last of the former partition before it reads what that one has. |
| Kafka canonical starts (`src/runtime/kafka_start.rs`, `src/runtime/kafka_offset_state.rs`) | `shuttle_a_start_racing_ownership_capture_finishes_before_the_cut_or_is_refused` exercises startup admission and capture under the same cold mutex and published ownership freeze. `shuttle_pending_start_seeds_survive_commits_acknowledgements_and_late_candidates` retains another unit's exact seed while the coordinator commits, an adopter releases its slice and a delayed initializer offers a different cut. These checks cover owner interleavings; the mutex and offer publication are outside ordinary record commits. |
| Checkpoint replication (`src/runtime/kafka_offset_state.rs`, `src/runtime/state_replication/checkpoint_announcement_shuttle_tests.rs`, `src/runtime/state_replication/branch_offers_shuttle_tests.rs`, `src/runtime/state_replication/replica_acknowledgement_shuttle_tests.rs`) | `shuttle_a_replica_acknowledgement_racing_the_quorum_wait_is_never_missed` races a Kafka offset commit's replica quorum wait against its replica's acknowledgement: the wait registers before it reads, so the acknowledgement always wakes it, and the wait has no deadline that could end it instead. `shuttle_a_quorum_wait_wakes_when_rebind_removes_its_only_replica` and `shuttle_a_quorum_wait_wakes_when_a_rebind_names_a_replica_that_holds_its_position` race the same wait against a schedule that takes the silent replica away, and against one that puts another replica in its place, whose report arrives before the schedule names it or after: the binding or the report always wakes the wait. `shuttle_an_offer_racing_the_end_of_an_announcement_is_always_announced` races a second offer against the announcer of the first finding its replica caught up: the second revision is always announced and acknowledged. `shuttle_an_offer_confirmation_ready_switch_and_later_history_converge_in_any_order` races an offer, a stale earlier-history confirmation, a replica not-ready/ready switch, and `CheckpointReplication::continue_lineage` into a later history: in every interleaving, the replica ends up confirming the revision in the later history and `newest` remains on record there. `shuttle_a_replica_ready_again_is_offered_the_newest_revision` races a replica that declined the owner's offers saying it is ready again against the announcer of one revision and the offer of a newer one: whichever comes first, an announcer offers the replica the newest revision after its switch, and the replica ends up holding it. `shuttle_a_retired_replication_ends_its_announcer` ends an announcer whose replicated state goes away while its replica never acknowledges. `shuttle_a_new_copy_send_end_return_and_schedule_change_leave_the_newest_copy_and_no_task` races new checkpoint offers, a `TargetLeft` send ending, the replica's return, and a schedule unassignment/reassignment: at most one offer or return-wait runs per replica, a replica that stays assigned always ends up holding the newest revision, and no task remains. `shuttle_an_absent_replicas_return_wait_ends_when_unassigned_or_retired` checks that an absent replica's single return-wait ends promptly on both schedule unassignment and state retirement even after repeated offers. `shuttle_changed_branch_offers_survive_new_copy_send_end_return_and_schedule_change` and `shuttle_changed_branch_return_wait_ends_when_unassigned_or_lifecycle_ends` verify the same coalescing, convergence and wait-termination properties for `BranchOfferLedger` (`BranchCheckpointsChanged`) across new publications, `TargetLeft`, returns, unassignment, and lifecycle drop. `shuttle_a_list_stored_beside_the_end_of_its_branch_is_offered_with_it` races a lifecycle that a save put on offer, and the save's wake-up, against the end of a branch over the loop that hands these offers out: the last offer names both, and no offer repeats the one before it. The model stands for the save, so the owner tests check when the save wakes the loop. `shuttle_an_announcement_racing_the_replica_wait_is_never_missed` races an owner's announcement against the replica task's synchronization and wait: an announcement that lands before the wait is kept as its permit. `shuttle_checkpoint_announcement_close_cancels_pending_dispatch` exercises the production task owner with close racing the first poll and close after dispatch starts: both cancel a dispatch that never becomes ready and release its retained announcer. `shuttle_an_owner_that_missed_an_acknowledgement_learns_of_the_newest_copy_once_it_is_back` drops the owner from membership and names it again while its replica acknowledges a revision and installs a newer one: the owner's wait for the replica always ends, and an owner that missed the acknowledgement learns of the newer revision. `shuttle_a_stopped_replica_waits_no_longer_for_an_owner_that_never_returns` and `shuttle_a_stop_racing_the_return_of_the_owner_ends_the_acknowledgement` tell the replica to stop while its owner is away, and while it returns: the acknowledgement always ends. Every order these checks rely on goes through the state or ledger mutex, notifications, cancellation tokens, watches, or `ArcSwapOption` publications, so there is no new Nervix-owned atomic memory-ordering claim. |
| Whether a replica takes offers (`src/runtime/state_replication/replica_readiness_shuttle_tests.rs`, `src/runtime/state_replication/checkpoint_announcement_shuttle_tests.rs`, `src/cluster/live_runs/shuttle_tests.rs`) | `shuttle_a_replica_that_installs_its_schedule_beside_an_offer_ends_up_with_the_newest_copy` races two offers against the installation of the schedule that has the replica take them: whichever comes first, the replica ends up with the newest copy. `shuttle_an_owner_goes_by_the_newest_of_two_answers_given_at_once` has the replica let two offers go at once while it installs that schedule: the owner ends up with the newest of the answers, so each takes its number while its note is held. `shuttle_a_refusal_for_good_ends_as_its_owner_goes_on_into_a_later_history` has every copy of the owner's history arrive damaged while the owner goes on into a later one and the replica reads the revision that names it: the replica ends up with the owner's copy of the later history. `shuttle_a_former_owners_last_offer_leaves_the_answer_to_the_present_owner_alone` races the last offer of a former owner against the schedule that names another one, whose offer the replica let go before: the present owner still hears that the replica takes its offers. `shuttle_an_owner_that_was_away_hears_that_its_replica_takes_offers_again` drops the owner from membership and names it again while its replica becomes able to take its offers: the owner ends up offering its newest copy. `shuttle_an_owner_goes_by_the_newest_of_several_answers` and `shuttle_an_owner_goes_by_a_refusal_that_follows_a_ready` change the replica's schedule several times beside offers: once nothing tells the owner any more, it goes by what the schedule said last. `shuttle_a_replica_named_as_an_announcement_ends_is_offered_the_newest_revision` races a schedule that names a replica against the end of the newest revision's announcer: the replica is always offered that revision. `shuttle_a_late_refusal_of_a_run_that_ended_stops_no_offer_to_the_next_one` races a refusal of a replica's earlier run against the member list naming the next one, and `shuttle_a_refusal_heard_while_the_list_names_an_ended_run_again_is_forgotten` has the list name the earlier run once more in between: the owner offers its copies to the next run in every order. The checks of the answers let every task end before they look at what the replica holds and at what the owner has on record. Every order these checks rest on goes through the lock of a note or of a placement's replication, or through a read-modify-write of an ArcSwap publication, whose internals remain opaque, so there is no new Nervix-owned memory-ordering claim. |
| Snapshot task and checkpoint writer ownership (`src/runtime/state_replication/tasks_shuttle_tests.rs`) | `shuttle_a_closed_snapshot_task_owner_is_waited_for_until_every_task_has_written` races a runtime closing the production task owner against three branches: one that stops in time, one ended at its stop grace that drops what it held, and one that never tells its snapshot task anything. The wait returns only once every task has made its last write, and a task that waited for its branch alone would hang it, which Shuttle reports as a deadlock. `shuttle_a_stopping_domain_waits_for_its_own_snapshot_tasks_and_keeps_late_ones` races a domain's stop against one branch of it that stops in time, one ended at its grace, a branch of another domain that keeps running until the stop returns, and a branch of the stopping domain that appears and stops while the stop waits and removes the domain's tracker. The stop returns only once both ended branches have written and never waits for the other domain's task, which would hang it; the late task is waited for by that stop or by the next one, which fails if a stop removes a tracker a starting task joined. `shuttle_a_stopping_domain_waits_for_the_checkpoint_writers_it_tells_and_the_ones_dropped` races a domain's stop, which tells one of its placements' checkpoint writers to write, against a placement dropped without its stop, a placement a reassignment aborts, and another domain's writer that keeps running until the runtime closes. The stop returns only once the told and the dropped writers have made their last write, never waits for the other domain's writer, which would hang it, and the aborted writer never writes although its guard goes away after the abort; the closing runtime then has the other domain's writer write. The task body stands in for the write; the trackers, the token and the map's shard locks are all Shuttle's, so registration, removal and cancellation interleave under the exploration. |
| Resolved state replication (`src/runtime/state_replication/routing_shuttle_tests.rs`) | `shuttle_state_replacement_and_retirement_fence_frames_in_flight` exercises the production routing owner: a frame can complete only on its selected lifetime, never change a successor, and cannot enter a route after retirement. `shuttle_a_route_published_as_later_owner_histories_begin_replicates_in_the_last_one` races the publication of a state's route against two later histories of its owner: whichever comes first, the state offers its checkpoints in the last one. ArcSwap internals remain opaque; these checks cover owner use and scheduling, with no new Nervix-owned memory-ordering claim. |
| Branch publication wake (`src/runtime/published_generation_shuttle_tests.rs`) | `shuttle_a_generation_published_ahead_of_its_offer_is_always_offered` races a branch that publishes three generations ahead of their offers against the snapshot task that registers for the wake, takes the mark away and offers the newest generation: the task ends having offered the last one and never offers an older one after a newer one. A publication whose wake or mark was lost would leave the task waiting, which Shuttle reports as a deadlock. `shuttle_a_branch_change_racing_the_snapshot_task_wait_is_never_missed` races a branch task that changes its live state twice, marking it dirty, and publishes when asked, against the snapshot task that registers for the wake, reads the mark and asks for a publication while it is dirty: the snapshot task ends having had the last change published, and the last publication leaves the state clean. A missed wake would leave it waiting while the state is dirty, which Shuttle reports as a deadlock. |
| Guest saves (`src/runtime/wasm_state_shuttle_tests.rs`; `src/runtime/wasm_state.rs`, `src/runtime/state_replication/state_sync_answer.rs`) | The checks run the production state of one WASM branch over a real store. `shuttle_guest_saves_reach_the_disk_whole_and_in_order` races three saves against the production snapshot task, a replica that asks twice and a reader of the disk: every copy is one whole save, none is older than the copy read before it, and the stop leaves the last save on the disk. `shuttle_replicas_fetch_the_save_they_were_described_while_the_guest_goes_on` has two replicas each ask for the state and fetch the revision they were described while the guest saves twice more, and neither answer replaces the copy the other is about to fetch. `shuttle_a_branch_holds_its_newest_save_and_at_most_the_one_being_written` counts the saves in the node's state memory while two replicas ask and a third leaves in the middle of its answer: never more than two, and one once every answer ended. `shuttle_an_evicted_branch_answers_its_replica_and_returns_from_its_last_save` races a branch leaving its unit against a replica's request and the key's return: the replica gets the last save, nothing of the branch stays in memory while it is away, and the returned key goes on from that save. `shuttle_a_reset_never_shows_an_ended_lifetimes_save` races a reset against a task of the lifetime it ends: the new lifetime's memory and disk only ever hold the fresh guest's first save. `shuttle_a_sync_behind_a_guests_rows_leaves_their_save_on_the_disk` asks for a save on request each time rows of the guest arrive, which leave before the save of their callback: whether the branch goes on or ends, the answer comes only once the disk holds the save of every callback whose rows had arrived. |
| Inferencer copies its replicas were told of (`src/runtime/inferencer_state_shuttle_tests.rs`; `src/runtime/described_copies.rs`, `src/runtime/inferencer_state.rs`) | The checks run the production state of one inferencer branch over a real store that keeps its copies in pieces. `shuttle_replicas_fetch_the_copy_they_were_told_of_while_the_branch_goes_on` has two replicas each ask for the state and fetch the copy they were told of while the branch takes two more batches and its periodic write runs: whichever of them replaces the stored copy, each replica fetches the whole copy it was told of, and once both have theirs the store keeps the selected copy alone. `shuttle_an_ownership_move_and_a_node_that_leaves_take_no_described_copy_away` hands the branch over while one replica asks and fetches and another leaves in the middle of its answer: the move carries the last batch, the replica gets its copy, and nothing is kept for the one that left once it asks again. |
| Stops that find an open branch question (`src/runtime/processor_unit_steps_tests.rs`, `src/runtime/route_teardown_tests.rs`, `src/runtime/branch_runtime/owner_question/shuttle_tests.rs`) | `shuttle_a_stop_ends_a_units_question_about_a_branch_wherever_it_waits` and `shuttle_a_stop_ends_a_routes_question_about_a_branch_wherever_it_waits` race a domain's teardown, which takes the domain's plan from the node and then tells the unit or the route to stop, with a batch whose branch the unit or the route still asks the partition's owner about. The model has no owner to ask, so every question fails and is asked again at once, and one that missed the stop would run into the check's step limit. Wherever the stop finds the question, it ends: a batch whose branch the node's table names runs, any other goes back to its source, and a route that ends no longer holds up the task that feeds it. `shuttle_a_stop_ends_a_question_the_owner_never_answers` races the same teardown, and an enforced stop, with a route's question that stays open: only the stop can end that one, so a missed stop is a deadlock. `shuttle_a_stop_ends_a_routes_wait_for_a_planned_move` races the stop of a domain whose plan is still on the node, and an enforced stop, with a route whose question every answer refuses because the partition's owner rests for a planned move. No move ends in the model, so here too only the stop can end the wait. |
| Removed deduplicator branch (`src/runtime/deduplicator_branch_removal_tests.rs`) | `shuttle_a_branch_keys_next_lifetime_never_sees_the_removed_branchs_keys` drives the production unit steps, dispatch and deduplicator branch task: the partition removes a branch while its key's next record arrives and a reader keeps resolving the state the node holds for the key. Whenever the removed branch ends, the next record waits for that end, the node holds neither an entry nor a route of the removed branch once the unit applied the removal, the next branch remembers its own record alone, and no publication shows one lifetime's keys as another's. |
| Copies of held rows (`src/runtime/reorderer/held_copy.rs`, `src/runtime/reorderer/held_copy_shuttle_tests.rs`) | `shuttle_a_stored_copy_of_held_rows_shows_the_end_of_one_event` lets a reorderer branch of two routes take and release batches while the checkpoint writer asks for its copies and reads each one batch at a time: every stored copy holds exactly what both routes held at the end of one event, no copy shows an earlier event than the copy before it, and the writer ends having stored the last event. A missed wake would leave it waiting for a changed branch, which Shuttle reports as a deadlock. `shuttle_no_copy_holds_a_row_a_graceful_end_refused` ends a branch gracefully, through the production end of its snapshot task, while the writer asks for, reads or stores a copy: the source hears that its row was refused only once the last stored copy holds no row, and nothing is stored after that. |
| Replica catch-up announcements and the held lifecycle (`src/runtime/branch_lifecycle_state_shuttle_tests.rs`) | `shuttle_an_announced_branch_racing_the_replica_round_is_never_missed` races an owner's announcement of a branch checkpoint against the replica task taking the pending announcements and waiting for the next: the task takes it whether it lands before the take, between the take and the wait, or during the wait. `shuttle_announcements_of_one_branch_keep_the_newest_pending` delivers two announcements of one branch in either order while the task takes them: an older one never replaces a newer one still pending. `shuttle_a_saved_lifecycle_is_held_as_a_later_owner_history_begins` races a unit's save, which holds the lifecycle it formed, against the installation of a later history of the same owner, which carries the lifecycles held so far into it: the node ends up holding the saved lifecycle in the later history, never the one before it. Its replicas are told of the saved one, or still of the one before it where the save was made for forgets alone. |
| A replica's wait for its node's next schedule (`src/runtime/state_replication/assignment_watch_shuttle_tests.rs`) | `shuttle_a_schedule_racing_a_replicas_round_is_never_missed` installs the schedule of a reset while the replica task runs the round that reads of the reset's new state, through the production wait and the production record of the entity's branch checkpoints. Whether the schedule lands before the task looks at its unit's assignment, while the round runs, before the wait or during it, the task fetches the checkpoint its owner catalogued once. A missed schedule would leave the task waiting, which Shuttle reports as a deadlock. The unit test `a_schedule_installed_while_a_round_runs_starts_the_next_one` holds the production task to the order the check relies on: it looks at the assignment before each round. |
| A claiming unit's wait for its replicas (`src/runtime/state_replication/replica_confirmation.rs`, `replica_confirmation_shuttle_tests.rs`) | `shuttle_a_replica_that_has_a_claimed_branch_already_ends_the_wait_for_it` races the wait for a claimed branch against a replica that has the branch already and reads the unit's catalog whenever it changes: whether it reads before the wait begins, meanwhile or later, it is asked for its copy and its report ends the wait. `shuttle_a_replica_in_the_place_of_a_lost_one_ends_the_wait_for_a_claimed_branch` races the wait against a schedule that replaces a lost replica: what the lost one reported does not count, and what the new one reports is never missed. `shuttle_a_branch_given_another_state_ends_the_wait_for_its_replicas` races it against a step of the unit that gives the branch another state, after which nobody reports the former one: the report about the unit's next lifecycle has the wait look for the new state in time. `shuttle_a_look_at_the_replicas_never_takes_back_what_a_wait_asks_them` races it against the answer to an offer of the same key while the schedule replaces the replica that had the branch: the answer can still find the former replica and take the mark back that the wait has just set for the new one, and then sets it again. A missed report would leave the unit waiting, which Shuttle reports as a deadlock. |
| A unit's lifecycle in a later history of its owner (`src/runtime/state_replication/lifecycle_saves_shuttle_tests.rs`) | `shuttle_a_first_lifecycle_saved_as_a_later_owner_history_begins_is_held_and_offered_in_it` and `shuttle_a_lifecycle_saved_as_a_later_owner_history_begins_is_held_and_offered_in_it` race the production save against the production installation of a later history of the same owner, before the node holds any lifecycle of the unit and after it held one: the node ends up holding the saved lifecycle in the later history, and a replica that asks is offered it there. `shuttle_a_lifecycle_stored_as_a_later_owner_history_begins_is_the_one_the_store_keeps` races a save of the unit's loop and one beside it against the same installation and against a replica's question, which has the lifecycle held before stored in the later history: once the save has ended, the store keeps the saved lifecycle, whatever it is asked to keep after that. `shuttle_an_offer_made_as_a_later_owner_history_begins_finds_its_assignment_in_it` races an offer against the same installation: an offer made in the later history finds the unit's assignment in it, so its announcer does not drop it. `shuttle_a_lifecycle_is_announced_to_a_waiting_restore_once_it_can_be_read` races the production save against a restore that waits for a lifecycle: the save announces the lifecycle only once the restore can read it. |
| Offers and saves of a partition's registry (`src/runtime/parametrizer_partition/lifecycle_offers.rs`, `lifecycle_offers_shuttle_tests.rs`) | `shuttle_a_creation_racing_the_partition_offers_is_never_left_unoffered` has a partition create two branches while its offers follow from their start: however the creations land against the follow's read, offer and wait, an offer names both, and a missed creation would leave the check waiting, which Shuttle reports as a deadlock. `shuttle_a_sync_racing_the_partition_offers_gets_every_branch_created_before_it` has two syncs ask for a save of the registry through the production `SaveRequests`, each once the partition created a branch, while the partition makes the offers both branches ask for: each request is answered, and by then a stored registry names the branch created before it. An answer taken from a save that began before the request would not have to name that branch. |
| Saves of a unit for a sync (`src/runtime/unit_sync/owner_shuttle_tests.rs`; `src/runtime/unit_sync/owner.rs`, `src/runtime/state_replication/tasks.rs`, `crates/checkpoint-replication/src/save_requests.rs`) | Each check runs the production loop of a processor's unit and the writers of its branches over a real state store, which every schedule finds empty. The processor is a deduplicator unless stated otherwise. Once a sync reports the unit's save, the store holds every record the unit had answered when the sync began. `shuttle_a_sync_saves_every_record_its_unit_answered_before_it` races the sync against records of two branches, of which the later one drives out an idle branch, against the regular saves and against another sync that is called off wherever it stands. `shuttle_a_sync_goes_on_with_the_loop_its_units_branches_are_handed_to` ends the unit's loop and starts another one with the branches it handed over. `shuttle_a_sync_of_a_unit_that_moves_away_reports_nothing_it_did_not_save` moves the unit to another cluster node: the sync has saved everything, or it goes on waiting for a node that runs the unit, and it never fails. `shuttle_a_sync_saves_again_after_a_move_that_is_given_up` freezes the unit for a planned move and gives the move up: nothing saved before the move stands once it has begun, and the sync ends with a save it made after the move. `shuttle_a_sync_saves_the_rows_a_unit_keeps_from_a_move_that_is_given_up` does so with a reorderer, whose branches hand over a copy without the rows they hold back, and gives the move up wherever that stands: once the sync ends, the newest copy of every branch has its rows and is in the store, and no hand-over takes them out again. `shuttle_a_sync_outlives_the_writers_and_the_replica_a_reassignment_replaces` replaces the unit's replica and with it the unit's writers: what was saved stands, and the sync learns of the new replica. `shuttle_a_sync_waits_for_the_history_its_unit_goes_on_in` names a later history of the owner before the node has learned of it: the sync waits for that history and marks the list of branches in it. A writer passed over, or an earlier save taken for the asked one, leaves a record out. A hand-over that outlasts the freeze of its unit leaves the rows of a branch out. A missed announcement, a save that a withdrawn one takes along, or one that counts on a branch that has ended leaves the sync waiting, which Shuttle reports as a deadlock. |
| A replica's copy for a sync (`src/runtime/unit_sync/copies_shuttle_tests.rs`; `src/runtime/unit_sync/copies.rs`, `src/runtime/state_replication/replica_catch_up.rs`) | `shuttle_a_followed_copy_misses_no_round_and_no_replacement` runs an owner's unit and the task with which a replica copies it, each over a state store of its own. The replica holds what the owner saved once. A sync has the owner save again and follows the copy, while an offer from before the sync's changes reaches the replica at any time and the task that copies is replaced, alone or together with every other task of the unit. The replica says that it holds the unit only once its store has every record the owner had saved, and it always comes to say so: a round that took the earlier offer for the newest one, or a sync that missed the end of a round or the replacement of the unit's tasks, would leave the check waiting, which Shuttle reports as a deadlock. |
| Backup capture, restore publication and reclamation (`src/runtime/backup_capture_fence.rs`, `src/runtime/branch_state_capture_shuttle_tests.rs`, `crates/consensus/src/restore.rs`, `materialized_state.rs`) | `shuttle_backup_cut_includes_pre_cut_branch_publication` includes every registered publication before a cut. `shuttle_a_cut_that_waits_for_a_publication_holds_up_no_other_one` has a publisher that leaves only once a second one has published, as a guest that gave up its worker thread while it saves goes on only once a thread is free, and requires a cut that waits for the first to let the second in. `shuttle_a_cut_waits_for_the_one_before_it` overlaps two cuts of one domain, as when a backup is taken again before the last one's job has seen that nobody awaits it, and requires them to read one after the other. `shuttle_a_save_that_begins_after_a_cut_asked_is_not_in_it` has a guest save once a cut has asked for its instant, while an earlier publisher keeps the cut waiting, and requires the save to stay out of the cut and to follow as soon as the cut has ended. `shuttle_a_forced_deduplicator_publication_holds_every_key_acknowledged_before_the_cut` and `shuttle_a_forced_window_publication_holds_every_step_acknowledged_before_the_cut` race a branch task's admissions or window steps against the cut's checkpoint request over the branch task's own command and input channels: once the task answers, the keyspace or window the capture reads holds every change acknowledged before the cut asked. `shuttle_a_forced_window_publication_holds_every_row_confirmed_before_the_cut` races a source that sends each row under a fresh acknowledgement root, and waits for the window to confirm it, against the same checkpoint request: the window the capture reads holds every row the window confirmed before the cut asked. The cut waits for the first acknowledged change and then races the second, because an unwaited cut reads before any acknowledgement in almost every schedule and bounds nothing. The fence's four checks explore random and PCT schedules only, since a publisher and a cut each spin while waiting for the other. Restored deduplicator and window checkpoints install through the same staged publisher and domain handle clear as the other kinds, so the restore checks below hold their installation order too; the unit test `a_restored_domain_drops_its_deduplicator_and_window_handles` requires that clear to drop both kinds' handles of the restored domain and only its own. `shuttle_restore_publication_and_handle_clear_precede_resume_and_fence_delayed_publishers` drives the applied-state authority guard against a successor generation and RESUME, requiring complete publication and cleared handles before activation. `shuttle_materialized_capture_names_exactly_its_branch_generation` races capture with an update and eviction. `shuttle_replica_synchronization_preserves_the_restored_materialized_revision` races delayed and current owner snapshots. `shuttle_restore_reclamation_holds_the_revision_through_queued_installation` races the reclamation guard with a successor generation and queued installer, requiring the borrowed revision to stay fixed through deletion and preserving the current installation. They register in the shared Shuttle inventory and use its exploration, nondeterminism and replay contract. |
| Domain clock (`src/runtime/domain_clock.rs`) | `shuttle_lifecycle_tests::concurrent_reads_of_one_installed_generation_never_decrease` checks the nondecreasing watermark; `a_clock_bound_to_a_replaced_generation_is_refused_by_revalidation` rejects a superseded generation; `readers_never_observe_an_installation_older_than_one_they_observed` prevents publication regression. `shuttle_delivery_sends_state_before_ticks_without_regressing_progress` explores the production observer and attachment delivery order across accepted ticks, same-generation unassignment and reassignment, and a generation change. `shuttle_an_attach_waiting_for_the_first_installation_observes_its_domains` races an attach's wait and lookup against the node's first installation of the committed domains and requires the lookup to find the domain and its clock. `a_logical_waiter_wakes_when_its_generation_stops`, `a_logical_waiter_wakes_when_its_generation_is_replaced`, `a_logical_waiter_wakes_when_its_domain_is_removed`, and `a_logical_waiter_wakes_when_a_replacement_mapping_reaches_its_deadline` cover each lifecycle wakeup. `shuttle_the_hold_of_a_capture_ends_with_its_pause_and_wakes_its_waiter` races the mark of a backup's copy against the pause that ends and a task that waits for the end: the waiter never sleeps on a hold that is over, and no mark outlives its pause. |
| Copies a node loads once for every user (`src/runtime/shared_loads.rs` and `src/runtime/shared_loads/tests.rs`) | `shuttle_concurrent_first_uses_of_a_key_share_one_load` races first uses of one key: exactly one of them loads it, and every other waits for that load without holding anything and then takes the copy it left. `shuttle_a_withdrawn_load_hands_its_key_to_a_waiting_use` withdraws a load while another use waits for it: the waiting use wakes and loads the key itself, and no use is left waiting. `shuttle_a_release_racing_a_new_use_never_leaves_a_released_copy_named` races the release of a copy's last holder against a new use of its key: the new use takes the live copy or loads a fresh one, and the map never names a copy that is gone. The checks drive the production map, with plain values standing for a model's session or a unit's guest figures; reference counts are real in every mode, so the checks claim nothing about their ordering. |
| The account of a unit's memory (`src/memory_accounts.rs`, `src/memory_accounts/shuttle_tests.rs`) | `shuttle_a_unit_that_takes_its_account_while_unused_ones_end_never_counts_apart` races the next copy of a unit, as it takes the unit's account, against the last thing its former copy held going away and against a report that ends every account nothing counts in: in every order the report shows what the unit held at one moment, and what the next copy holds is in each later report together with what comes after it. An account that ended while a copy still counted in it would leave those bytes in the node's total and in no graph node's figure. The check drives the production accounts and the counts they are part of; reference counts are real in every mode, and the shard guard under which an account is lent and ended is what the check schedules. |
| A held count that only grows (`crates/execution/src/held.rs`) | `shuttle_raises_racing_from_several_tasks_count_the_largest_size_once` races raises of one `HeldGrowth` from three tasks, as the branches running one model session each read its pool as their jobs end: whatever the order, the count keeps the largest size raised, the raises add exactly that size to the line and the total between them, and the guard's drop takes all of it back. |

RabbitMQ's production batch reader has two registered Shuttle checks:
`shuttle_a_cancelled_read_hands_over_every_delivery_once_and_in_order` and
`shuttle_a_batch_deadline_racing_cancellation_preserves_every_delivery`. Modeled delivery,
cancellation and physical-deadline events race the real reader; handover plus the unread stream
must contain every delivery exactly once and in order. Lapin deliveries are opaque payload
storage, so these checks make no claim about Lapin's synchronization or network implementation.
The host check `shuttle_individual_settlement_preserves_every_delivery_until_its_own_graph_outcome`
races three independent graph completions through `IndividualBatch`: successful positions are
ACKed individually, only the refused position is NACKed, and no sibling loses its graph waiter.
`shuttle_individual_settlement_keeps_admitted_graph_work_until_transport_recovery` makes one
rejection fail while a sibling's graph wait remains unresolved. That sibling must still deliver
its outcome before recovery, and confirmed plus retained positions partition the original batch.
Ordinary owner tests additionally measure the real drain-root counts during each transport
confirmation and partition confirmed versus retained positions after a failed rejection.
The four `@rabbitmq_consumer_modes` public outlines cover eight one-/three-node examples in the
ordinary and Deloxide active, order and stress selections. All four diagnostic lanes apply to
their shared host lifecycle paths; restore stress keeps its existing selection. No new atomic
publication or memory-ordering contract is introduced, so no new Loom model is required.

The broker ingestor confirmation, refused payload confirmation, reconnect and read interruption
checks, the brokered emitter confirmation window's checks and the MQTT and SQS read cancellation
checks are the interleaving evidence of the
[connector delivery standard](./connector-contract.md#connector-delivery-standard). A change that
adds a protocol on those paths adds its check beside them.

The checks of WASM acknowledgement holds (`src/runtime/wasm_checkpoint_shuttle_tests.rs`), of guest
saves against their writes, replica rounds, evictions and resets
(`src/runtime/wasm_state_shuttle_tests.rs`), and of the durability barrier use the same runner and
replay contract. Among them,
`shuttle_an_abandoned_writers_synchronization_keeps_the_barrier_until_it_ends`
and `shuttle_an_abandoned_writers_failed_synchronization_still_refuses_what_it_covered` hold a
synchronization round to the storage job that runs it: a writer that stops waiting frees neither the
barrier nor the round's failure. Their state semantics live in the WASM state documentation; they do not turn Shuttle
into a disk or replica simulator. [Deterministic interconnect simulation](./interconnect-simulation.md)
and Cucumber cover the network and process behavior outside this in-process scheduling boundary.

`shuttle_a_vocabulary_atomic_is_a_scheduling_point_in_the_server_build`
(`src/shuttle_selection_tests.rs`) holds the selection itself to account: in the server's Shuttle
build, an operation on the vocabulary crate's `AtomicTimestamp` must advance Shuttle's
scheduling-point count, which it can only do when the feature reached that dependency's atomics.

### Memory-ordering models

A claim that one thread's writes are visible to another because of an ordering, rather than
because both threads were scheduled in some order, is checked under Loom. Loom runs a model once for
every schedule and every reordering the C11 memory model allows that it can distinguish, so a
`Release` weakened to `Relaxed` shows up as an execution in which a reader sees the flag but not the
write it was meant to publish. A model drives the actual synchronous production owner from Loom
threads with Loom's atomics, both selected through the primitive boundary by the package's `loom`
feature. When a protocol is embedded in asynchronous orchestration, the synchronous protocol is
made independently testable and the runtime uses that same owner; a copied algorithm, a witness
that a join or an extra lock publishes, or a real atomic does not make a model.

The execution, interconnect, consensus and server crates, the model harness and the fake connector own a `loom` feature, and each forwards it to the
primitive crate and to every dependency that owns one, so the whole library graph of each builds
with Loom's primitives. `just cargo-clippy-loom`, whose package checks also run in `just lint`,
lints every Loom build:
the models and their harness, the primitive boundary, and the server and consensus libraries both
as they ship and in test mode, where models of their owners are compiled.

Each model names its invariant with an `InvariantId` and runs through
`nervix_model_harness::loom::explore`, which explores it to exhaustion: no preemption bound, no
permutation or time budget, a branch limit of 1,000 thread switches per execution that fails the
model rather than ending the search, and Loom's full thread count. A Loom setting in the environment
that would change that search is refused. A completed search prints a record naming its invariant,
its execution count and its bounds, and `just test-loom` accepts nothing else as a completed model.

Discovery, model execution, qualification and checkpoint replay use the workspace's `loom` build
profile. It inherits `dev`, retains debug assertions, overflow checks and the server's allocation
instrumentation, and compiles with optimization level one to reduce the allocation frames on Loom's
fixed coordinator stack. It carries no debug information, so the `loom` CI job's instrumented server
build fits its runner ([The Loom build's memory](developing-nervix.md#the-loom-builds-memory)). A
failure still reports its panic location, Loom's location trace and its checkpoint, and a backtrace
names its functions without their files and lines; a replay that needs those lines or a debugger
builds with `CARGO_PROFILE_LOOM_DEBUG` set to `line-tables-only` or `full`. Qualification applies
each weakening to a copy of the working tree that builds, incrementally, into its own
`loom-qualification-build` target directory, and every file it copies or restores takes a fresh
modification time, so a weakened build never stands in for the working tree's or satisfies another
qualification.

The coordinator starts and joins the model body without touching protocol state. The body and
participants started through `nervix_model_harness::loom::spawn` each request a 1 MiB coroutine
stack for instrumented allocators and debug frames. The coordinator retains Loom's fixed default
stack; its initial allocation and spawn path must fit before the larger body stack can run.
Loom forwards that request to its coroutine implementation, whose allocation units need not be
bytes. Its five thread slots include the coordinator, body and at most three other participants.
The harness stack model executes a 64 KiB frame on both the body and a participant; reducing the
stack request must reproduce the overflow and replay it from its checkpoint. Scheduling and
memory-ordering checks still explore to exhaustion.

`crates/model-harness/loom-inventory.toml` registers every model by invariant. `just test-loom`
lists the `loom_*` library tests of every registered package built with its `loom` feature, and a
run over the whole inventory fails when a registered invariant's test is missing, ignored or did not
complete, or when a discovered model is unregistered. Each model runs in its own process, and the
command reports how many models it discovered, selected, executed and saw complete; a filter that
selects none fails. A failed model leaves `target/loom-failures/<package>/<invariant>/`: the Loom
checkpoint of the failed execution, the run's output, and metadata naming the invariant, revision,
toolchain, Loom version and exploration bounds. `just test-loom-replay` resumes Loom from that
checkpoint with location tracking and tracing, so the failed execution runs first. The artifacts
hold model output only, never payloads or secrets. For a pull request labeled `loom`, CI runs the
models in its dedicated `loom` job, which uploads the failure directory, and their qualification
in the loom-qualification jobs. Invariant IDs use ASCII letters, digits, dots and hyphens, so
these paths are valid artifact names; metadata retains the exact Rust test name used for replay.

Every model whose claim depends on memory ordering registers a weakening that must make it fail.
The two cancellation models whose claims hold for one location in every ordering,
`execution.cancellation.cancel-on-drop` and `execution.cancellation.disarm`, have none, because no
weakening of an ordering can break them. `just test-loom-qualification`
applies each to a copy of the working tree, requires the model to fail with the registered message,
and requires the checkpoint of that failure to replay it. This is what shows a model depends on the
ordering it claims, rather than passing because something else synchronized its threads. A
weakening whose original text no longer appears exactly once fails as well, so changing an owner's
ordering means revisiting its qualification.

Successful qualifications retain `target/loom-qualification/<qualification-id>/` as well: the
counterexample checkpoint, the checkpoint advanced during replay, both outputs and metadata with
the revision, toolchain, exploration bounds and complete registered weakening. CI uploads these
records whether the qualification job passes or fails. To replay a retained counterexample, restore
its recorded revision, apply its recorded weakening in an isolated worktree and run
`just test-loom-replay <directory>`; replay against the unweakened owner is a different check.
The isolated build copy is still removed after qualification, and an unsuccessful control retains
its output and any checkpoint it produced.

Loom models a `SeqCst` access as an acquire or a release, and models only `fence(SeqCst)` exactly. A
protocol in which each side writes one location and then reads the other, such as a dispatch that
raises the in-flight count before it reads the closed flag while a fence closes the gate before it
reads the count, is therefore written so that its correctness follows from acquire and release
alone. The side off the hot path reads the other side's count with a read-modify-write, which reads
the newest value in that count's modification order: either the hot side's read-modify-write came
first and the cold side's read sees it, or the cold side's came first and the hot side's
read-modify-write acquires it, and with it the write the cold side made before. That is exact in the
C11 model and checkable by Loom, and it costs the hot path nothing. The qualification of such a
model weakens the cold side's read-modify-write to a load, which is the store-buffering fault the
protocol rules out.

Loom's own limits bound every claim. It does not model every relaxed behavior the C11 model permits,
and an operation inside a third-party dependency, such as a `triomphe` reference count or an
`arc-swap` publication, is invisible to it and excluded from the claim rather than given a fictional
model. The client batch and endpoint request admission fences and the fence of an ingestor's read
take their quiesce decision from such a publication, so their models check the counts that the
admission or the read and the drain reach by read-modify-write, and the publication's own ordering
stays outside the claim. A relay's subscription definition is another: an attachment and a
redefinition each put a sequentially consistent fence between their own write and the read of the
other's, but the attachment's write is its registration in the relay's list of sessions, an
`arc-swap` publication, so the protocol has no Loom model and its Shuttle check orders the two. The
state store's durability barrier orders each writer's ticket after the write it covers and each
synchronization's start before its flush, but those writes and the flush are the database's, inside
its own synchronization, so it has no Loom model either; its Shuttle checks hold which tickets a
synchronization covers. A standalone counter carries no cross-location claim, whatever its ordering.
Relay branch following is such a case: the parametrizer partition's table that the units of a
branch's graph nodes follow, and that presence reads, is replaced by `arc-swap` read-copy-update and
announced on a watch, with no Nervix-owned atomic beside them, so it has no Loom model; its Shuttle
checks order its publications against observers and a removal against a batch of the same branch. A
relay's branch parts keep their places, batches and readers under locks scoped to one part, one
reader or one partition's containers, so they have no Loom model either. Checkpoint replication is
another: its announcement and progress change under one placement's lock, and its wake-ups are the
boundary's `Notify`, with no Nervix-owned atomic beside them, so it has no Loom model either; its
Shuttle checks order an announcer's end against offers, and a wait's registration against reports
and announcements.

| Invariant | Claim | Model and qualification |
| --- | --- | --- |
| `execution.cancellation.publication` | A job that observes its cancellation also observes every write its awaiting caller made before the cancellation: raising the flag releases and observing it acquires. The witness is read the moment the job observes the cancellation, before any join could order the two threads | `loom_a_job_that_observes_cancellation_observes_every_write_made_before_it` (`crates/execution/src/cancellation.rs`); fails when either the raising store or the observing load is weakened to `Relaxed` |
| `execution.cancellation.cancel-on-drop` | Dropping an armed obligation cancels its job: once the drop is ordered before a check, every clone of the job's signal reports it, and a check never loses a cancellation an earlier check observed | `loom_dropping_the_obligation_cancels_every_later_check_of_the_job` |
| `execution.cancellation.disarm` | A disarmed obligation never cancels its job, whether the job checks while it is disarmed or after it is dropped. Disarming writes nothing, so the model has a single schedule and fails if disarming or the drop after it ever raises the flag | `loom_a_disarmed_obligation_never_cancels_its_job` |
| `execution.data.release-meets-waiter` | A release of the node's total and a request that starts to wait for room meet: the release takes its bytes off the total and then reads the count of waiting requests, the request counts itself and then reads the total by read-modify-write, so the release serves the request or the request sees the released bytes | `loom_a_release_sees_a_waiting_request_or_the_request_sees_the_release` (`crates/execution/src/data.rs`); fails when the request's read of the total is weakened to a plain load |
| `execution.data.engagement-meets-waiter` | A quiesce engagement and a request that starts to wait for room meet: the engagement marks its scope and then reads the count of waiting requests by read-modify-write, the request counts itself and then reads the scope, so the engagement serves the request or the request sees the engagement | `loom_an_engagement_sees_a_waiting_request_or_the_request_sees_the_engagement`; fails when the engagement's read of the count is weakened to a plain load |
| `runtime.relay-dispatch-gate.entry-fence` | A relay dispatch fence counts every dispatch that finds the gate open: a dispatch raises the in-flight count before it reads the closed flag, an engagement closes the gate before it reads the count, and both reach the count by read-modify-write, so one observes the other | `loom_a_fence_counts_every_dispatch_that_finds_the_gate_open` (`src/runtime/relay_channel_loom_models.rs`); fails when `let in_flight_dispatches = self.in_flight_dispatches.fetch_add(0, Ordering::AcqRel);` weakened to `let in_flight_dispatches = self.in_flight_dispatches.load(Ordering::Acquire);` |
| `runtime.relay-dispatch-gate.lease-publication` | A fence that takes its lease observes everything each dispatch it counted did under its permit: leaving releases and the fence's read of the count acquires | `loom_a_lease_follows_what_every_counted_dispatch_did_under_its_permit` (`src/runtime/relay_channel_loom_models.rs`); fails when a dispatch's leaving is weakened from `AcqRel` to `Relaxed` |
| `runtime.relay-dispatch-gate.drain-wakeup` | The last dispatch to leave a closed gate wakes the fence waiting for it: either the fence's read of the count sees the dispatch gone, or the dispatch's leaving acquires that read and observes the gate closed | `loom_the_last_dispatch_to_leave_a_closed_gate_wakes_its_fence` (`src/runtime/relay_channel_loom_models.rs`); fails when `let in_flight_dispatches = self.in_flight_dispatches.fetch_add(0, Ordering::AcqRel);` weakened to `let in_flight_dispatches = self.in_flight_dispatches.load(Ordering::Acquire);` |
| `runtime.relay-dispatch-gate.reopen-publication` | A dispatch that finds the gate reopened observes what the protected mutation changed while it was closed: reopening releases and the dispatch's read of the flag acquires | `loom_a_dispatch_that_finds_the_gate_reopened_observes_the_protected_change` (`src/runtime/relay_channel_loom_models.rs`); fails when `.store(!state.engagements.is_empty(), Ordering::Release);` weakened to `.store(!state.engagements.is_empty(), Ordering::Relaxed);` |
| `runtime.relay-dispatch-gate.state-read-reopen-publication` | A read of a relay's state that finds the gate reopened for such reads observes what the protected mutation changed while they were held: reopening releases their flag and the read's look at it acquires | `loom_a_state_read_that_finds_the_gate_reopened_observes_the_protected_change` (`src/runtime/relay_channel_loom_models.rs`); fails when `.store(holds_state_reads, Ordering::Release);` weakened to `.store(holds_state_reads, Ordering::Relaxed);` |
| `runtime.state-assignment.admission-fence` | An operation admitted under a runtime-state binding that a rebind supersedes either observes the new binding and is refused, or finishes before the rebind returns with everything it did visible to the rebinding side: the operation counts itself in before it reads the binding, the rebind publishes the binding before it reads the count, both reach the count by read-modify-write, and finishing releases what the read acquires | `loom_an_operation_admitted_under_a_superseded_binding_never_outlives_its_rebind` (`src/runtime/state_store_loom_models.rs`); fails when `while admitted.fetch_add(0, Ordering::AcqRel) != 0 {` weakened to `while admitted.load(Ordering::Acquire) != 0 {` or `.fetch_sub(1, Ordering::Release)` weakened to `.fetch_sub(1, Ordering::Relaxed)` |
| `runtime.client-ingestor.admission-fence` | A client batch whose admission races a quiesce is either counted by the drain that follows the quiesce or refused before anything is dispatched under it: the admission tracks its root by read-modify-write before it reads the quiesce publication, the quiesce publishes before the drain reads the root counts, and the drain reads each count by read-modify-write, so one side observes the other | `loom_a_client_batch_racing_a_quiesce_is_counted_by_its_drain_or_refused` (`src/runtime/client_ingestor_loom_models.rs`); fails when `self.outstanding.read()` weakened to `self.outstanding.load(Ordering::Acquire)` or `self.ownership_handoff_outstanding.read()` weakened to `self.ownership_handoff_outstanding.load(Ordering::Acquire)` |
| `runtime.client-ingestor.stop-fence` | A client batch whose admission races a stop is either in the work the stop's drain reads or refused before anything is dispatched under it: the admission counts the batch among its ingestor's work by read-modify-write before it reads the quiesce publication, the stop publishes its quiesce before its drain reads the work, and the drain reads it by read-modify-write, so one side observes the other. A stop's drain waits for no root that has yet to resolve, so the work is all that tells it of the batch | `loom_a_client_batch_racing_a_stop_is_work_its_drain_counts_or_refused` (`src/runtime/client_ingestor_loom_models.rs`); fails when `self.admitted.read()` weakened to `self.admitted.load(Ordering::Acquire)` |
| `runtime.endpoint-request.admission-fence` | An endpoint request whose admission races a quiesce is either counted by the drain that follows the quiesce or kept out of the graph: the admission counts the request among its ingestor's work by read-modify-write before the read of the quiesce publication that lets it in, the quiesce publishes before the drain reads the work, and the drain reads it by read-modify-write, so one side observes the other | `loom_an_endpoint_request_racing_a_quiesce_is_counted_by_its_drain_or_kept_out` (`src/runtime/ingestor_quiesce_endpoint_loom_models.rs`); fails when `self.admitted.read()` weakened to `self.admitted.load(Ordering::Acquire)` |
| `runtime.ingestor-read.suspension-fence` | A read an ingestor's loop begins while the ingestor is being suspended is either counted by the drain that follows the suspension or never begins: the loop counts its read by read-modify-write before it looks at the quiesce publication, the suspension publishes before the drain reads the count, and the drain reads it by read-modify-write, so one side observes the other. A poll of a paced ingestor begins through the same step | `loom_a_read_racing_a_suspension_is_counted_by_its_drain_or_never_begins` (`src/runtime/ingestor_quiesce_reads_loom_models.rs`); fails when `self.reads.read()` in `src/runtime/ingestor_quiesce_reads.rs` weakened to `self.reads.load(Ordering::Acquire)` |
| `runtime.local-drain.moving-batch` | A batch a node publishes into a relay while a drain observes the domain is never missing from the observation: the relay admits the batch before the node lets it go, the observation reads every relay's admission sequence before and after the node's count, and acquiring the node's release makes the admission visible to the closing read | `loom_a_batch_published_while_a_drain_observes_is_never_missing_from_it` (`src/runtime/local_drain_loom_models.rs`); fails when `self.admitted.load(Ordering::Acquire)` weakened to `self.admitted.load(Ordering::Relaxed)` |
| `runtime.local-drain.taken-batch` | A batch a reader takes from a relay while a drain observes the domain is never missing from the observation: the reader's node counts the batch before the relay stops counting it as unread, the observation reads the relay before the node, and taking the batch out of the unread count releases the node's count to the observation that acquires it | `loom_a_batch_a_reader_takes_while_a_drain_observes_is_never_missing_from_it` (`src/runtime/local_drain_loom_models.rs`); fails when the update that takes a batch out of the unread count is weakened from `AcqRel` to `Relaxed` |
| `runtime.local-drain.handed-on-batch` | A batch a relay hands on to its reader while a drain observes the domain is never missing from the observation: the batch counts as unread before the relay hands it on, the observation reads the relay's transit before its unread batches, and handing on releases the unread count to the observation that acquires it | `loom_a_batch_a_relay_hands_on_while_a_drain_observes_is_never_missing_from_it` (`src/runtime/local_drain_loom_models.rs`); fails when `self.handed_on.fetch_add(1, Ordering::Release);` weakened to `self.handed_on.fetch_add(1, Ordering::Relaxed);` |
| `runtime.local-drain.taken-in-row` | A row an ingestor takes in from a read while a drain observes the domain is never missing from the observation: the ingestor counts the row as its work before the read ends, the observation reads the unfinished reads before the nodes' work, and ending the read releases the row's count to the observation that acquires it | `loom_a_row_an_ingestor_takes_in_while_a_drain_observes_is_never_missing_from_it` (`src/runtime/local_drain_loom_models.rs`); fails when `self.word.fetch_sub(items, Ordering::AcqRel)` in `src/runtime_drain_count.rs` weakened to `self.word.fetch_sub(items, Ordering::Relaxed)` |
| `runtime.local-drain.flush-completion` | A message a force flush resumed is admitted work to a drain observation that sees the flush complete: the participant resumes the message before it completes its obligation, the observation reads the obligations before the node's work, and acquiring the completion makes the resumed message visible | `loom_a_message_a_flush_resumed_is_seen_by_a_drain_that_sees_the_flush_complete` (`src/runtime/local_drain_loom_models.rs`); fails when `self.force_flushes.load(Ordering::Acquire)` weakened to `self.force_flushes.load(Ordering::Relaxed)` |
| `runtime.local-drain.buffered-arrival` | A batch a route takes into a buffer a force flush releases while a drain observes the node's admitted work, and whose arrival ends before the drain arms its next wake (the window between two of a drain's passes, in which no wake of it is armed, so the arrival's announcement reaches nothing), is in the work the drain's synchronized reading holds, and when the arrival saw the registration the reading also reads its count: the arrival counts itself before it publishes the arrival with a second update of the work-count word, which the drain's synchronization acquires. The drain registers as the domain drain does, with the node's admitted work and then the relay's transit, before it arms any wake. With no drain registered, the arrival counts nothing beyond the work. Notification is outside every Loom model, so the model holds the arrival in that window rather than relying on its wake | `loom_an_arrival_in_a_flushed_buffer_is_counted_by_a_drain_or_wakes_it` (`src/runtime/local_drain_loom_models.rs`); fails when `self.word.fetch_add(0, Ordering::AcqRel);` in `src/runtime_drain_count.rs` weakened to `self.word.fetch_add(0, Ordering::Relaxed);` |
| `runtime.local-drain.kept-arrival` | A batch a node took in from a relay that leaves the node's hands while a drain observes the node's admitted work, and has left them before the drain arms its next wake, is either still in the work the drain's synchronized reading holds, or, when the leaving saw the registration, its arrival is read: the leaving counts the arrival before it publishes the arrival with a second update of the work-count word, which the drain's synchronization acquires. A batch that left before the drain registered is in place for the drain's first flush. Notification is outside every Loom model, so the model holds the leaving in that window rather than relying on its wake | `loom_a_batch_that_left_a_nodes_hands_is_counted_for_the_drain_that_reads_after_it` (`src/runtime/local_drain_loom_models.rs`); fails when `self.word.fetch_add(0, Ordering::AcqRel);` in `src/runtime_drain_count.rs` weakened to `self.word.fetch_add(0, Ordering::Relaxed);` |
| `runtime.acknowledgement.confirmed-after-resolved` | A reading of a tracker's confirmed roots never counts a confirmation without the resolution before it: a root's resolution is counted before its owner confirms it, the count of the confirmation releases the resolution, and a reading acquires the confirmed total before it reads the resolved one | `loom_a_reading_never_counts_a_confirmation_without_its_resolution` (`src/runtime_ack/loom_models.rs`); fails when `self.confirmed.hand_on(Ordering::Release)` in `src/runtime_ack.rs` weakened to `self.confirmed.hand_on(Ordering::Relaxed)` |
| `runtime.acknowledgement.answered-before-let-go` | A reader that finds a row's holder at rest finds the row's answer on its way to its source: the holder answers for the row, which counts the root's resolution, before it lets go of the work the row was, and the reader acquires that work count before it reads the tracker. The channel that hands the outcome to its owner stays opaque | `loom_a_reader_that_finds_a_rows_holder_at_rest_finds_the_answer_on_its_way` (`src/runtime_ack/loom_models.rs`); fails when `self.word.fetch_sub(items, Ordering::AcqRel)` in `src/runtime_drain_count.rs` weakened to `self.word.fetch_sub(items, Ordering::Relaxed)` |
| `runtime.domain-rest.turn-behind-reading` | A unit of a [domain at rest](#a-paused-domain-at-rest) that takes a turn behind a still reading of its node knows that it rests, so it starts no result in time. The node has the unit rest before it reads the unit's admitted work by read-modify-write. The unit counts the turn as admitted work before it looks up its course, and lets go of it once a row it started has a root. So the reading holds the turn or its row, or the turn acquires the reading. A flag that orders nothing stands for the course, whose channel stays opaque | `loom_a_turn_behind_a_still_reading_starts_no_row_in_time` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.admitted.read()` in `src/runtime/entity_gate.rs` weakened to `self.admitted.load(Ordering::Acquire)` |
| `runtime.domain-rest.flush-behind-reading` | The same holds for a flush that the unit is asked for behind a still reading: the unit owes it before it looks up its course, and the reading takes the owed flushes by read-modify-write | `loom_a_flush_behind_a_still_reading_starts_no_row_in_time` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.force_flushes.fetch_add(0, Ordering::AcqRel)` in `src/runtime/entity_gate.rs` weakened to `self.force_flushes.load(Ordering::Acquire)` |
| `runtime.domain-rest.row-between-readings` | A result that starts after one still reading of its node, and whose outcome is known before the next one, shows in the rows the next one counts. The count rises within the turn that starts the row, and a reading that no longer holds the turn acquires its end before it takes the count, so the count itself needs no ordering | `loom_a_row_that_came_and_went_between_two_still_readings_shows_in_the_count` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.admitted.read()` in `src/runtime/entity_gate.rs` weakened to `self.admitted.load(Ordering::Acquire)` |
| `runtime.domain-rest.row-on-its-way` | No still reading counts a result whose outcome is open. A row counts only once its root has begun, and the reading takes the count before it takes the roots by read-modify-write, so a count that holds the row leaves its root for the reading to find | `loom_a_still_reading_counts_no_row_that_is_on_its_way` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.outstanding.read()` in `src/runtime_ack.rs` weakened to `self.outstanding.load(Ordering::Acquire)` |
| `runtime.domain-rest.record-left-parked` | A reading that finds a turn over also finds the share that the turn parked on `REQUIRED WAIT`. The turn counts the parked share before it lets go of its admitted work, and the reading acquires the end of that work before it looks for parked shares, so their count needs no ordering of its own | `loom_a_reading_that_finds_a_turn_over_finds_the_share_it_parked` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.admitted.read()` in `src/runtime/entity_gate.rs` weakened to `self.admitted.load(Ordering::Relaxed)` |
| `runtime.domain-rest.record-left-waiting` | The same holds for a record that a branch keeps for another one, in a correlator until the partner arrives and in a WASM guest until it decides: the branch publishes that it keeps one before the turn lets go of its admitted work | `loom_a_reading_that_finds_a_turn_over_finds_the_record_its_branch_keeps` (`src/runtime/domain_rest_loom_models.rs`); fails when `self.admitted.read()` in `src/runtime/entity_gate.rs` weakened to `self.admitted.load(Ordering::Relaxed)` |
| `runtime.ownership-handoff.unflushed-input` | The drain of a planned move sees a row on its way through a WASM guest. The row counts as its unit's admitted work, then as input its guest has yet to be asked to flush, then as admitted work again in a route's buffer. It counts at each place before it leaves the last one, and the drain reads the admitted work on both sides of the guests, so each acquiring read finds the row or what it left behind | `loom_an_ownership_handoff_drain_sees_a_row_on_its_way_through_a_guest` (`src/runtime/local_drain_loom_models.rs`); fails when `self.admitted.load(Ordering::Acquire)` or `self.unflushed_guests.load(Ordering::Acquire)` in `src/runtime/entity_gate.rs` weakened to `Relaxed` |
| `runtime.ownership-handoff.flush-completion` | The ownership handoff's drain sees either an unfinished flush or the admitted message it resumed: it acquires flush completion before it reads admitted work. Parked work is retained for transfer and does not hold this drain | `loom_an_ownership_handoff_drain_sees_work_resumed_before_flush_completion` (`src/runtime/local_drain_loom_models.rs`); fails when `self.force_flushes.load(Ordering::Acquire)` in `src/runtime/entity_gate.rs` weakened to `self.force_flushes.load(Ordering::Relaxed)` |
| `runtime.entity-drain.own-work` | Work a unit starts by itself, such as a timer that fell due, a forget of keys it gave away or a claimed row it takes in, either shows in the reading a planned move's drain makes after it published the unit's freeze, or the unit finds itself frozen: the unit counts the work before it looks at the freeze, the drain publishes the freeze before it updates the same count, and both reach the count by read-modify-write, so one observes the other. An ingestor's host relies on the same order, with the quiesce decision in place of the freeze: it counts the input it takes in before it reads the decision. A flag stands for the freeze and the decision, whose `ArcSwap` stays opaque | `loom_counted_work_shows_in_a_drains_reading_or_sees_what_the_drain_published` (`src/runtime_drain_count/loom_models.rs`); fails when the drain's update of the count is weakened from `AcqRel` to `Relaxed` |
| `server.state-assignment.drained-publication` | A state-assignment drain observes every write an operation admitted under the superseded assignment completed before it returns; `ArcSwap` internals stay opaque | `loom_assignment_drain_observes_every_completed_materialized_publication` (`src/runtime/state_store_loom_models.rs`); fails when `.fetch_sub(1, Ordering::Release)` in `src/runtime/state_store.rs` weakened to `.fetch_sub(1, Ordering::Relaxed)` |
| `interconnect.relay.irreversible-admission` | Concurrent runtime admission and transport cancellation choose exactly one irreversible relay verdict, and a later participant cannot overwrite the winner | `loom_admission_and_cancellation_choose_one_irreversible_verdict` (`crates/interconnect/src/connection/relay_admission_choice.rs`); fails when the verdict's `compare_exchange` from pending is weakened to a `swap` |
| `runtime.kafka-offset-state.snapshot-revision` | A Kafka offset snapshot stamped with a commit's revision encodes that commit's offset: the commit stores the partition's offset before it advances the revision, the snapshot reads the revision before the offsets, and advancing releases what reading the revision acquires | `loom_a_snapshot_carrying_a_commits_revision_carries_its_offset` (`src/runtime/kafka_offset_state.rs`); fails when `LsmSequence::advance` is weakened from `SeqCst` to `Relaxed` |
| `server.backup.cut-includes-publication` | A quiesced backup cut waits for every branch state publication that registered before the cut closed, then reads every write those publications completed: closing and registering are read-modify-writes of one word, a publication leaves with a release and the closing, which succeeds only when none is registered, acquires | `loom_a_cut_includes_every_registered_publication` (`src/runtime/backup_capture_fence.rs`); fails when a publication's leaving is weakened from `Release` to `Relaxed`, or the closing from `AcqRel` to `Release` |
| `server.backup.cut-generation` | A branch state publisher that enters after a backup cut acquires the cut generation and sees the coordinator's writes before it: reopening extends the closing release sequence, and a publisher's registration acquires it | `loom_a_publisher_acquires_the_cut_generation` (`src/runtime/backup_capture_fence.rs`); fails when the registration is weakened from `AcqRel` to `Release`, or the closing from `AcqRel` to `Acquire` |
| `harness.loom.coroutine-stack` | A model body and the participants it spawns run debug frames with allocation instrumentation on the coroutine stacks they request, while Loom's coordinator only starts and joins the body | `loom_model_coroutines_support_instrumented_debug_frames` (`crates/model-harness/src/loom.rs`); fails when the stack request is cut to `4_096` |

The cancellation protocol these models check is the bounded executor's. `Cancellation::armed`
creates both ends of one job's cancellation: the executor keeps the obligation while its caller
awaits the job and moves the signal into the job, which checks it between its bounded units.
Dropping the awaiting caller drops the obligation and cancels the job, which keeps its memory charge
until it returns; observing the job's value disarms the obligation first, so an ordinary completion
never reports itself as cancelled. The executor keeps admission, charges and cancellation policy;
the protocol it runs is the one the models explore.

Connector entity regrouping preserves the existing production owners and synchronization protocols.
One composition path on each side, `runtime::ingestors::composition` and
`runtime::emitter_connectors::composition`, opens every connector; the conversion of each entity's
plan lives in `runtime::ingestors::<connector>` and `runtime::emitter_connectors::<connector>`, and
concrete engines live below entity modules in their connector crates. Kind declarations, the host
policy an entity declares and startup label derivation add no hot-path shared state, lock,
concurrent map or memory-ordering protocol: a unit's host keeps the intake its entity declares as a
copied value for its whole lifetime. The registered `composition_shuttle_tests` compose units through
the production path under each read policy and explore a pause that meets the read, the dispatch and
the replay, a domain stop that meets an unacknowledged intake or a replay, the rebinds that
replace a replica of a running unit's domain offsets while it commits them through its host handle,
and the stop of a unit another node took over, dropped (`shuttle_a_drop_ends_a_composed_unit_waiting_for_its_replica`), or ended by an enforced stop (`shuttle_an_enforced_stop_ends_a_composed_unit_waiting_for_its_replica`), each of which ends wherever it finds the unit, although the unit's replica may never confirm the position it waits for.
OTEL entities delegate to one private encoder.
The HTTP and WebSockets endpoint wrappers share an intake owner whose drop still ends the exact
binding lifetime. Their existing host Shuttle checks and lifecycle Deloxide lanes remain the
concurrency evidence; moving these owners requires current inventory paths, not a new protocol model.
The client producer hands its batches to the same request intake, and
`shuttle_each_request_gets_its_own_acknowledgement_through_the_shared_intake` drives that production
intake with an HTTP request and a client batch at once, decided differently, and holds each sender to
the outcome of its own acknowledgement root. The end of a connector's instance is its host's to
publish: `shuttle_a_connectors_instance_ends_for_it_only_after_its_host_loop_closed_it` explores a
host loop that reads, takes a message in and meets a stop at any point while a task of its connector
waits on the token of its handle's `cancellation` service. The token is cancelled only after the loop
has closed the instance and let its host go, so a connector that watches the token never cuts work a
planned stop still waits for.
[One lifecycle on both sides](./connector-contract.md#one-lifecycle-on-both-sides) states the
contract these checks hold.

## Independent Ingestor Units

Ingestor, quiesce, status, readiness and ACK-root registries are keyed by `DomainNodeUnitRef`. A host
resolves its exact entries during preparation and retains its handles on record paths. Each
quiesce control owns one bounded scalar retained-payload buffer; no per-instance shared map is
reached by intake. Route runtimes and branch checkpoints carry their `NodeUnitRef` owner.

For an unchanged source on the same unit, one task at a time owns the connector. The graph's
retiring copy settles its current read, a temporary reader keeps following the original pause
mode, and the next copy waits for that reader to settle its final read before replaying the
buffer. The quiesce ends the temporary reader when the unit is dropped, stopped or given up.
A changed subscription is installed after closing the old one.

A handoff's `Units` target freezes and drains only the selected units. A whole-model `Entities`
target expands the installed unit declaration together with retained counters and ACK roots, so
work remains visible across publication. Release retains the original controls and lease identity;
late ingestor teardown cannot retire a sibling or a replacement readiness handle.

The fake-connector Shuttle check
`shuttle_an_instance_handoff_leaves_a_sibling_running_and_cannot_release_its_replacement` explores
intake, one unit's handoff/stop, continued sibling delivery and replacement admission. Deloxide
workloads exercise real start, stop, drain and failover beside the unit-local tracked buffer and
checkpoint locks. These are lifecycle and interleaving claims; no new cross-location memory-ordering
protocol is introduced. The concurrent-map ledger records preparation, observation and retirement
frequency for each affected registry, including the execution-owned immutable MQTT client cache.

### What a pause keeps for the next copy

A unit's quiesce control, with the payloads its `ON QUIESCE` mode retained, lasts as long as the
node runs the unit. A copy of the unit only borrows it. When a statement replaces the copy, the copy
that stops leaves the control registered with everything in it, and the next one takes it over with
the mode of its own definition. The same holds when a copy stops before it has delivered what an
earlier pause retained.

The end of a hold ends the pause and nothing else. A hold ends at its deadline,
`ENTITY_GATE_DEADLINE`, whether or not the next copy runs by then. The release takes the hold's
cause off the exact control the hold engaged. It reads no registry and decides nothing from the
copies that run, so it cannot race the stop of one copy or the start of the next. A copy that starts
later finds an open control and replays what it retains.

A control ends once, with its unit, and whoever ends it reports how many payloads it discarded:

| The unit ends because | Where the count is reported |
| --- | --- |
| a statement drops its ingestor, or replaces it with one of another entity | in the statement's answer, as retained payloads |
| its domain stops | in the answer of the `STOP`, as `discarded with the ingestor session` |
| its node shuts down | in the warning about what the shutdown cut, of kind `ingestor_pause_buffer` |
| an applied schedule no longer runs it on this node, because another node owns it now or its ingestor has fewer instances | in a warning on this node, with the ingestor and the unit |

A changed unit layout withdraws the metric series of the units it stops, but for the four of a
control that goes on, which it writes until its unit leaves the node. Those leave with the unit.

What a pause retained goes ahead of everything the unit reads after it. The loops replay before they
read, but a pause can also end while a loop has input in hand that it read last. The host therefore
delivers what the control still retains first, and only then reads the decision it takes the input
in under. A pause that begins meanwhile ends that delivery and decides on the input behind what is
still retained, and a stop ends it too. One decision takes in the whole of an acknowledged batch, so
a pause that ends between two of its messages lets neither pass the other. Such a batch is
dispatched as ingest groups of its own, so the host first hands on the rows a replay left in the
open group.

A copy that stops can have input in hand that nothing acknowledges and that its transport therefore
never presents again. The host hands it to the control as a pause would, behind everything retained
and within the bound and the overflow policy of a `BUFFER ... ON OVERFLOW` mode, and the next copy
delivers it. Input of which some messages were already decoded is work in motion instead. The copy
delivers the rest of it before it ends, as it does with a payload it replays, because the next copy
could not tell which part is missing. What still ends with the copy is a polled answer whose body is
arriving, and input not decoded yet that meets any other mode, a stop of the domain, a shutdown or
an ownership handoff. An acknowledged batch stays unconfirmed, and its transport presents it again.

The checks in `src/runtime/ingestors/kept_payload_shuttle_tests.rs` hold these rules over the
production loop, host, control and hold release; see [Protocols and their
checks](#protocols-and-their-checks).

## Independent Emitter Instances

Emitter tasks are keyed by `NodeUnitRef`, and the emitter status, readiness, confirmation-wait,
buffer and pool-wait registries by `DomainNodeUnitRef`, so two instances of one emitter on one node
never share a registry entry; each task resolves its entries when it starts and retains the handles
on record paths. An instance registers as one reader of each relay unit it serves, and its relay
interaction keys its sources by relay and unit. A batch of partition `p` therefore reaches only the
instance that serves `p`, and a partition's handoff fence waits only for the backlog of its own
readers. No new synchronization protocol or cross-location memory-ordering claim is introduced: the
relay units, their dispatch gates and the routed admission are the existing owners.

The Shuttle check `shuttle_emitter_instances_receive_only_their_partitions_while_a_sibling_moves`
explores one batch sent into each of four partitions read by the two instances of an `INSTANCES 2`
emitter, while instance 1 fences its partitions, withdraws its receivers and registers their
successors. It asserts that instance 0 receives exactly the batches of its own partitions and is
acknowledged for them, and that each batch of instance 1 reaches the receiver of its own partition
at most once or ends unacknowledged, never a sibling.

## Live Cluster Policy

Runtime timing and resource bounds are immutable publications through the governed `ArcSwap`.
Control-plane installation remains serialized by runtime admission. A new client attachment
captures its grant and each worker batch keeps that attachment's row bound; no record consults a
shared policy map. HTTP preparation captures its typed header-byte and field-count bounds once per publication.
Snapshot owners observe changed intervals at the existing bounded replica-poll boundary, without
a new wait/notify protocol or changes to checkpoint/acknowledgement ownership.

A live node-unavailability interval change wakes the existing control-plane health watch. Retained
watchers read the installed interval again when deriving their next deadline. The production-owner
`cluster::peer_health_watcher::shuttle_tests::shuttle_a_policy_change_racing_a_retained_health_wait_is_never_missed`
check, registered in the Shuttle inventory, races installation against wait registration without a
peer deadline: a lost wake leaves it deadlocked. It runs 1,000 random schedules and 1,000 PCT schedules
at depth three, each with the harness's 10,000-step limit. These searches supply the modeled random
data that fair `select!` polling requires. The separate nondeterminism run repeats 100 random
schedules twice for each search. Paused-clock unit tests separately check elapsed transition timing
and unchanged publication. This check establishes notification liveness for the explored schedules;
it makes no memory-ordering claim about the governed `ArcSwap` implementation.

Retained waits on runtime availability also end when another set of recorded runs answers this node's
health probes ([Application Health And
Availability](./interconnect.md#application-health-and-availability)). The production-owner
`cluster::run_probes::shuttle_tests::shuttle_a_first_answer_racing_a_retained_wait_is_never_missed`
check races a run's first answer against wait registration. The member has no observation and so no
deadline, and a lost wake leaves the check deadlocked. It runs 1,000 random schedules and 1,000 PCT
schedules at depth three. Paused-clock unit tests separately check that a run whose probes keep
failing leaves the set by time alone.

The application's `NodeInitialization` uses the primitive once-publication owner to open public
policy-dependent work after live-policy catch-up and handler registration. Session and configured
HTTP intake read that same publication before admission; it changes once per process and carries
no row, batch or persisted state. The returning-parameter public scenario holds initial discovery
through the existing test-pause owner and exercises observation, refusal and release. Its async
pause, network waits and standard-library once publication remain outside the blocking-lock detector.
The diagnostic parameter workloads reach the surrounding tracked owners; the public scenario and
external partition recovery verify admission and observation during an isolated process restart.

### Processor Completion Observation In Tests

The testing-only processor-flush seam borrows one pause from the command-pause registry by its
exact domain/processor identity, releases the map guard before waiting and removes the one-shot
entry after release. The shared pause owner declares that bounded test protocol. The scenario and
failed-body cleanup release the pause; another processor and a later completion pass an
already-claimed pause.
Ordinary builds contain neither that call nor its registry. It observes a real flush obligation
before completion without changing the drain count or the product's flush and gate deadlines.

### Ingestor Read Observations

Read and poll loops retain their outcome counters, raw payload/byte counters and poll histogram.
Registration and inspection alone reach the exact-unit read history registry; no recurring read,
payload, acknowledgement or poll resolves labels or reaches that map. A broker interruption still
passes every gathered message into its existing intake path. Observation introduces no wait,
notification, ordering fence or tracked lock. Registry withdrawal follows the existing exact-unit
retirement boundary and preserves sibling handles. Poll timing excludes cadence waiting and graph
intake. The counters do not establish a memory-ordering or delivery guarantee.

An endpoint ingestor's binding retains its unit's request outcome counters from the moment it is
bound. A request or WebSocket frame increments exactly one retained child per bound ingestor, on
the request path that already decided its outcome, without resolving labels or reaching the
registry. The pre-read refusal check decides without counting, so a request is counted once,
where it is answered.

### Ingestor Rate-Limit Allowances

An ingestor that writes `RATE LIMIT` gives each execution unit one allowance, a
`nervix-rate-limit` limiter of direct clauses that the one task admitting the unit's payloads owns:
the broker loop's host, or a client connector's request intake. Admission and the read budget
borrow it exclusively, so the allowance takes no lock and publishes nothing; the hold, rejection and
program-rejection counters are children the unit resolves when it starts and withdraws with its
other series. No shared map is reached by a read, a payload or a hold.

A source-holding broker loop may wait for allowance before starting a read. Its timer ends at the
allowance deadline or an intake change, and the loop services its ingest group's flush cadence
meanwhile. The read count starts only when the loop asks the transport. At intake an excess
payload becomes a `THROTTLED` refusal, so the read and its batch settlement can finish without
waiting for allowance. A client producer's worker judges each row of a submitted batch in order:
`SKIP` consumes excess rows as `THROTTLED` errors and reports them with their wait duration, while
`PAUSE` stops at the first excess row, admits earlier rows, answers the remaining suffix `NotTaken`
(releasing credit immediately), and tells the endpoint to suspend admission across all producers of
the ingestor until the limiter's refill instant.

`shuttle_a_spent_allowance_holds_the_broker_loop_back_through_a_quiesce_until_it_returns_or_the_ingestor_stops`
exercises the pre-read wait. `shuttle_planned_operations_settle_an_excess_payload_once` covers
a read that reaches its rate-limit decision while a planned operation drains the unit.
`shuttle_per_row_judgement_answers_every_row_once_and_reopens_admission_no_earlier_than_the_limiter`
exercises per-row client-producer judgement and `NotTaken` admission pauses against quiesce
changes, producer ends and stops. The allowance's exclusive transactions keep the engine's Shuttle
and Loom evidence. `rate-limit-capacity` holds the read budget's capacity equal to what admission
takes at the same instant. The host path is async and takes no tracked lock.

Kafka's allowance maintenance pauses the consumer's fetches in one job of the existing per-consumer
connector control turn and then polls the driver's stream on the ingestor's own task, as a read
does, so what wakes the held future costs no job. A rebalance the stream yields takes one more job,
which applies it and pauses the partitions it assigned. The end of the step the loop waits for, a
stop or a quiesce ends the future at any point and leaves a job it started running. The hold
therefore notes that its pauses are changing before it admits a job, and that they are settled only
once it saw the job end; a later read or hold that finds them changing takes the same control turn
and resumes or pauses them anew. An acknowledgement or a rejection can finish a rebalance the hold
left behind, so a refused pause is noted with the consumer rather than told to whoever waited for
the job. `shuttle_a_hold_or_read_stopped_anywhere_leaves_the_next_read_no_paused_partition`,
`shuttle_a_hold_pauses_anew_after_a_rebalance_whose_failure_nobody_saw` and
`shuttle_a_hold_pauses_anew_after_an_acknowledgement_ended_a_failed_rebalance` explore that protocol
over the production control turn, hold and consumer context.

The held stream reaches the existing rejection-floor lock when a real broker rebalance runs its
callback, and the jobs reach it as they record what they paused. The active, order and stressed
`kafka-allowance-rebalance` workloads exercise both during the hold, with a quiet driver and with one
that logs. Native wake delivery is outside detector evidence, and so is a pause that meets the driver
starting the same partition: that race is between the driver's own threads, and the regression in
Nervix's fork of librdkafka owns it.

### Ingestor Acknowledgement Observations

The broker and paced loops record acknowledgement outcomes, transport acknowledgement and
rejection outcomes with their durations, resumes, suspensions and unconfirmed stops through the
same exact-unit children the read observations retain, registered with them and withdrawn with
them; no recurring path resolves labels or reaches the registry. Typing the acknowledgement wait's
outcome changes no ACK-tree transition: an expired `ACK TIMEOUT` still ends only the wait, and the
silent root, its completion and the batch's confirmation hold are kept exactly as before, so drains
and ownership handoffs wait as they did. The transient-failure gauge reuses the emitter's
task-bound failure projection: each ingestor host binds a closure over its unit's existing status
publication when it starts, a scrape loads the current binding, and dropping the host withdraws
only its own binding by pointer identity, so an ending predecessor never clears its replacement.
These observations add no wait, notification, ordering fence or tracked lock, and establish no
memory-ordering or delivery guarantee.

## State Table Reads

[State Inspection](./state-inspection.md) describes the statements that read state and what they
guarantee. This section owns how a node reads the state of a unit beside the work that changes it:
page by page for `SHOW ... STATE`, and as counts for `DESCRIBE`.

### Finding the branches

One reader serves every kind of state. A page loads the published [branch
table](./branch-owned-runtime.md#the-branch-table) of its unit's partition, one immutable version,
and walks it in key order: through the range of keys its condition selects, from the position it
continues after. It looks each branch up by its key when the walk comes to it. A page therefore
keeps no list of keys, takes no lock on the table, and adds no work to a record, a batch or an
acknowledgement. A branch may begin, change or end while a page runs. None of that waits for the
page, and the page finds each branch as it is when its turn comes.

A node learns of a committed state before it has installed what the state gives it, and a node that
has just started has installed nothing yet. In between, a unit that has just moved to the node
stands there as nothing, or as the node had it the last time it ran the unit. So a page compares the
placement its node's committed state records for the unit with the one the node has installed, the
move that brought the unit there included. Every move has an identity of its own, so a unit that
left and came back is not taken for the one that was there before. The page waits until the two
agree (`Runtime::follow_read_unit`), before it takes any memory and within the time it has to wait.
It compiles its condition afterwards, because the functions a condition calls are installed with the
domain.

The same wait covers the branch tables. A node that has just installed a partition, or follows a new
owner of it, shows no table until the owner's has reached it. The page subscribes to all its node
announces before it looks at any of it: the committed states the node has applied or failed to
apply, its domains, the domain's installed revisions, the changes of its partition services, and the
partition's table. A move puts another service in the place of the one the page waits for, before
the node installs the rest of the move's schedule. The page then waits for the table of that one.
When that happens after the wait, while the page waits for memory, its walk finds no table. The page
then gives its memory back and waits again, within the same time.

The owner of a partition tells a follower of its next change only, and otherwise looks at its
followers with each expiry scan or snapshot. The table of a quiet partition would so reach a node
long after a unit has moved there. A page therefore asks the owner for the table while it waits
(`Runtime::ask_for_partition_table`), and after a failure asks again once
`OWNERSHIP_HANDOFF_POLL_INTERVAL` has passed. The owner's answer, its own news and every other
announcement of the node have the page look again, whichever comes first.

A table that the node does show can still lack a branch that a unit of the node restored, one whose
record a relay's unit kept while it could not ask the owner, or one that a unit takes over from
another partition. The page waits in the same way until the partition's owner has [confirmed the
table or replaced it](#branch-processor-state), and while the partition count changes, until the node
has looked for the branch in every partition that it can come from. When that change ends, the tables
of the other partitions count no more, so the page waits for its own partition's owner [once
more](#the-end-of-a-transition). A unit can also ask for that after the page's wait. The page then
finds the table unsettled as it is about to list by it, gives its memory back and waits again. A
page of a processor's state reads the unit's restore signal before the table, so it never goes by a
table that the unit is about to ask about.

A unit comes with the application of the committed state that places it. So the page waits for the
unit only until an application of that state, or of a later one, has ended
(`AppliedRuntimeRevisions::may_still_bring`). It reads this before it looks the unit up, so it finds
all that the application brought. A unit that is not there by then is not known to come: the
application failed, perhaps at another domain, or the node runs no graph. The page is refused. A
later committed state that moves the unit on ends the wait as well.

While keys move to other partitions, a branch can stand in the table of the unit that held its key,
in the table of the unit that claimed it, or in both. The page then loads the tables of every unit
its keys can come from or go to, and loads them all once more. A claimant shows a branch before the
holder forgets it, and a key moves at most once in an epoch. So a branch that moved while the first
tables were being loaded, and is missing from both, stands in the claimant's second table. The
unit's published holdings tell which copies of its keys it answers for.

That is so on a node that hears of every step. A node that was out of reach of the claimant can hear
only that the branch left the holder's partition, and then no table on it names the branch. The walk
therefore also passes the branches that these views [note as gone from their
partition](#partition-transitions-and-key-claims) (`BranchWalk::across_change`), and the page looks
each of them up like any other. It adds a row only where a unit has state of the branch, so one that
has ended shows no longer than its state is there.

### What is read of a branch

| State | What a page reads |
| --- | --- |
| The records of a materialized relay | The state installed for the whole unit, which the page takes once as it begins, so a unit that moves away meanwhile hides none of its records. A graph no scheduler has placed keeps one state for each branch instead. A stopped domain runs no unit, so the page opens the copy this node stored last and walks its keys in key order. In a running domain that copy can be from before the unit left the node, so a page that finds no state installed is refused as `not_ready`. |
| The keys of a deduplicator and the rows of a window processor | The immutable generation the branch published last, which the node's registry of published states finds by the branch's placement. The registry's guard ends before the generation is read. A deduplicator's branch keeps its keys in the order it admitted them, so the page itself brings them into [the order a read lists them in](./state-inspection.md#sources-by-kind), a bounded number at a time. |
| The state an inferencer carries | The generation the branch published last, which the installed replication routes find. A page keeps the generations its condition was asked about. Where no condition is asked about the records, it finds each branch's generation again as it copies it, one after another, so it holds one of them in memory beside its columns, and it leaves out a branch that has given up its state by then. The header table also reads the branch's replication progress, under that branch's own progress lock, which no wait crosses. |
| The rows a reorderer or a correlator holds | What the branch task answers: the ready copy of what the branch held at the end of its last event ([Rows a branch task holds](#rows-a-branch-task-holds)). |

For the kinds that publish their state, a key without a published state means that the branch has
none only once the unit has loaded every branch it starts with. The page asks the unit's restore
signal before its first lookup and again after its last one. It answers `not_ready` when the unit
had not finished loading or has ended. Keys a deduplicator still keeps past their time are left out
by one reading of the domain clock for each page, and the branch is not touched for it.

### Memory and time of a page

The owner uses bounded scratch for the page and its encoded reply. The bound is twice the working
set of a snapshot section and a transfer chunk. Stored state takes its own State Read and Data
admissions. A read that needs a larger working share returns its earlier share before waiting again.

A page needs a charge only while it has examined nothing. Afterwards it takes a charge only while
the share has room for it now (`Reservation::try_grow_to`), and where one does not fit it ends with
its position, also when it has found no row yet. The keys of a deduplicator that a page keeps while
it looks for the next ones are charged before it reads their branch. Taking a row charges what
gathering it into columns allocates and, for a page another node reads, the row's part of the
encoded reply, so writing the reply waits for no memory. A window whose branch has not continued
from its checkpoint yet has only its sealed bytes to show, and opening those follows the same rule:
the first one a page opens takes what it needs of the page's shares, and every later one opens only
within what the node has free at that moment.

Once a page has something to answer with, it looks for rows until its deadline. It looks at the
clock before each branch, after each answer of its condition, and once in every cooperative unit of
the rows it only goes past. What it can go without then, such as opening one more window, ends at
the deadline as well. Gathering the rows it found runs after the search, so a page that reached its
deadline still answers with them. The search yields at every cooperative unit.

A page that has nothing to answer with yet is given up only for waiting, never for working. Its
progress (`ReadProgress`) tells the one from the other: a page waits for others while it has no
memory to run in, while work it submitted waits for a permit or for room, and while it awaits the
task of a unit or of a branch. An owner that has not yet applied the committed state a page was
planned by, or not yet installed the unit as that state places it, waits for that first, before the
page takes any memory ([When the schedule changes during a
reply](./state-inspection.md#when-the-schedule-changes-during-a-reply)). Whoever runs the page
follows its progress (`ReadProgress::answer_of`). All of its waits together may take the time the
page has to wait, and its own work uses up none of that. So a page that goes past a million keys
before the first one it may return comes to that one, and its work is never thrown away for the next
page to begin with again. For a page another node reads, that time runs from the arrival of its
request, so it covers the memory the request is read in, and it covers the memory of a refusal too
([State Table Page Operation](./interconnect.md#state-table-page-operation)).

### Rows a branch task holds

Reorderer route buffers and correlator pending sides stay exclusively owned by their branch task. A
read reaches them through two cold requests, one to the unit's task and one to the branch's, scoped
by the `NodeUnitRef` of the processor unit and the branch key.

For each key its walk comes to, a page asks the unit task which branch it runs for that key
(`FindStateBranch`). A count asks once for all of them (`ListStateBranches`). Both reads reach the
unit task on a channel of its own beside its commands, and it answers from its own branch registry
by cloning the running tasks' handles, without waiting for any branch. So input dispatch is never
held behind a branch's answer, and the read never waits behind a command or a step. A branch a step
of the unit is changing is not named, since its task is stopping for that step. While the unit
task's restore is pending, the branches its lifecycle names are not installed yet and hold rows no
branch task can copy, so it answers that it is unrestored, which the read reports as `not_ready`.

The reader then sends the branch task one `Inspect` command and waits on a `oneshot` reply. The
branch task answers at once, between two of its events or beside the one it runs ([Control Commands
Beside Data Work](#control-commands-beside-data-work)), with the ready copy of what it held at the
end of its last event: a snapshot of the immutable journal each reorderer route and correlator side
keeps of the rows it holds. The reader goes through that snapshot on its own task and copies the
views of the rows the page takes. The copy borrows nothing the task keeps mutable, and changes
neither what the branch holds nor when or in which order it releases it.

A task that has ended, or that stopped serving commands while it runs the input still queued after
its stop, drops the request. A unit takes a branch from its registry before it stops the branch's
task, so the reader asks the unit for the key once more. It reads the branch that took the ended
one's place, and leaves the key out when the unit runs none for it. A task that ended while the unit
still lists it fails the read as `owner_unavailable`. The command channel's capacity of one bounds
what the request queues, and the page's time limit bounds its wait for both answers. A reply to a
reader that left is discarded.

Answering takes the branch task constant time: the copy it answers with is taken as each event
begins, two pointer copies and at most one small allocation for each route or side that holds rows,
and, while a reorderer holds rows, one that lists its routes. The reader's work takes time
proportional to the entries of the journal it goes through. A page lists a side's entries, goes to
its position and then on row by row. A count goes through the whole journal once: it adds up the
rows and bytes of each held batch, and counts each batch the pending records keep alive once, by
identity, without copying or measuring the records themselves.

A journal is the base of entries it held when the base was built and the groups of changes made
since, newest first. A route records a change for each batch it takes and empties its journal when
it releases what it holds; a side records one for each record that starts or stops waiting and
empties its journal when its last record leaves. The copy taken as the next event begins commits every
change recorded since the last copy as one group, which keeps a single change inline and otherwise
takes the list the changes were recorded in, and later groups share the earlier ones; a copy of a
journal that holds nothing commits nothing and starts the journal again empty. Once what a route or
a side released since its base outnumbers what it holds, that copy rebuilds the base from what is
held, so a reader walks at most three entries or changes for each one held, and a rebuild costs a
constant amortized over the releases that start it. An entry is a row view and its arrival time,
with a waiting record's key and the values it observed, never an acknowledgement, so what a copy
keeps alive changes no outcome; a copy keeps only the views a reader still copies from alive, and a
reorderer's or a correlator's newest publication, which is such a copy, the views of the batches or
records it lists. The number under which a side took an entry, and the arrival sequence of a
reorderer's row, stay the same for as long as the row is held, so they are the position a page
continues after. `just bench-processor-branches` measures what a branch task spends
on each batch, a reorderer's and a correlator's included, and what the ready copy adds to a batch
alone.

The request adds no lock or shared map on the record path. The journal is owned by the branch task
like the buffers it follows, and its snapshots are shared only by reference count. The branch
task's event count is a task-local integer incremented once per handled event.

### Counts of a unit

A `DESCRIBE` counts everything each unit keeps, in no particular order, and copies no row. Only a
node that has installed the unit as its committed state places it counts it, and one that has not
answers `not_ready` at once. The reader then gives back what it holds, [waits until the node has
installed the unit](./state-inspection.md#summaries-in-describe) and asks once more. A relay's
records are counted from the one publication of the unit's branches the count finds, each branch's
record as it stands when its turn comes, or, in a stopped domain, from the stored copy. The
published kinds are counted from the newest generation of each branch; the list of these generations
is complete before the first branch is counted, so a branch that begins or ends waits for the walk
over the registry and never for a count. A reorderer's or a correlator's unit is counted branch
after branch, and a branch that ends before its turn is left out.

Only a relay whose partitions are moving needs more, because the holder and the claimant of a key
can both keep its record for a moment. The reader of its description first collects the keys every
unit holds, a census, and then tells each unit which copies to leave out of its count. A unit whose
keys changed since the census answers `not_ready`. The census is charged to the state-read class and
bounded by one session transfer. It is admitted together with one share of the class for the counts
this node serves itself, which must not wait for the class while the read holds part of it. The
share begins empty and the census grows without waiting. A count the share has no room for, or a
census the class has no room for now, ends the attempt: the read gives everything back and runs
again once it was granted what the attempt needed.

A page of rows takes no census. Its reader asks the units a key can be in one after another and
keeps one copy of each branch, which the rows' own answers tell apart.

### Cost and evidence

`just bench-state-inspection` measures a read beside the work it reads, on one host. A materialized
relay owner holds 1,024 branches of 63 KiB rows and keeps applying records. A window branch retains
1,024 such inputs and keeps publishing its window. Both run on an executor resolved for an 8 GiB
node, alone and with a concurrent reader that
builds owner-side pages of the whole state, at the default row bound and within a tenth of the 64
MiB session transfer bound. The benchmark prints the cost of each application or publication, with
and without the reader. It requires the reader to complete pages during the measurement, and a page
it holds to keep the rows it took while the owner goes on past them. It also prints how long a page
takes under conditions that fix the key, bound it or read the rows. Its bodies also run in
`bench-smoke`, where instrumented timings are coverage, not performance evidence.

The reads add no publication, wakeup or lock of their own and make no cross-location
memory-ordering claim, so they have no Loom model. What they do rest on is checked where it lives:

- The Bolero property `state-table-pages` draws a table that changes between the pages of one read
  and requires that every row that lasts through the read arrives exactly once and in its order.
  `state-table-moving-keys` requires the same of a table whose keys move between its units, over the
  production lanes, the rank of each copy and the merge of pages.
  `deduplicator-key-order` requires the same of the keys of one deduplicator branch, whichever keys
  it forgets between two pages, and compares each page with a sorted reference.
- The Shuttle checks of `runtime::processor_state_inspection::shuttle_tests` race inspections with a
  branch task that runs its batches beside its commands through the production driver, using the
  production request, answer, reorderer buffer and ready copy. Every answered copy holds exactly the
  whole batches the task had finished, in arrival order, also while a batch is under way; a request
  the task no longer takes is refused, and a task that ended answers nothing. A batch that waits for
  room the test grants only once the branch answered an inspection taken during the wait shows that
  the answer never waits for the batch; a planned stop sent during that wait ends the branch only
  after the batch, and a drop ends it at once, without the batch.
- The Shuttle check of `runtime::parametrizer_partition::followers::read_shuttle_tests` reads a
  partition's table page by page while its owner publishes new branches, evictions and expiries. A
  branch that lives throughout is passed exactly once, on the owner's node and on a follower.
- Turmoil loses part of a page's stream to a partition of the network, repairs it and replaces the
  connection, with the production request types. With whole nodes, it moves one partition of a relay
  while a reply is about to ask for its rows. The reading node learns of the move later than the
  former owner in one plan and cannot reach that former owner in the other, and the read returns
  every row once in both.
- Owner tests cover pages that end at each of their bounds, a unit that is still restoring, a branch
  that ends while it is asked, tables read while keys move, and received pages whose descriptor or
  bodies disagree with each other or with the read.
- The public scenarios read states of every kind to their end in small replies, on one and three
  nodes, while records keep arriving, and hold a key's claim before its installation and before the
  holder forgets it to check that the read lists the branch once.
- The progress lock of an inferencer's branch is the only tracked lock a read takes. The inferencer
  inspection workloads reach it in the [diagnostic lane](#diagnostic-deadlock-detection). The
  requests to the unit and branch tasks and the waits for memory are invisible to that detector.

The controls that hold a claim are a bounded test protocol keyed by domain, processor and claim
phase. Each phase retains one armed pause; its keyed read and conditional removal release every
shard guard before the pause's watch wait. One atomic claim lets only one key wait at that phase,
while other claims proceed. The scenario waits at most 60 seconds for a phase to be reached and
releases both phases explicitly; ordinary scenario teardown releases and clears any remaining pause
after a failed step. The shared one-shot `pause_command_if_armed` owner carries this bounded source
contract for its exact `CommandPausePoint`; the processor hooks only select their phase's point.
Product builds use borrowed no-op hooks and retain no pause lookup or wait.

## Retained Emitter Lifecycle

One emitter task exclusively owns `EmitterLifecycleState` and its concrete connector. A completed
suspension advances the state to resumption before the next await; cancellation during resume
therefore retains that exact owner and does not repeat an already completed suspension. The owner
keeps driver confirmations, prepared requests, staged commit state and their ACK guards through
failure and cancellation. Retry timing and finish deadlines remain the host's responsibility.
Composition is an explicit lifecycle operation. Its one admitted entry from the task is initial
installation, including a retry while `Unavailable` still holds no instance. A narrow expectation
at that operation states the phase; an `Open` instance never reaches composition again. This keeps
pool or executor admission refusals retryable before installation without reconstructing a running
connector during recovery.
The registered Shuttle check races a scripted resume with cancellation through this production
owner and verifies one opening, one completed suspension, and that close is refused before a
finish outcome is received. A failed stop withdraws that close permission; a deadline-free terminal
ending records its unfinished disposition explicitly. It models no native
transport or reference-count ordering.

The diagnostic catalogue compiles the fake connector library directly in
`deloxide-connector-harness`, since it is otherwise only a test dependency of the server. The
registered retained-lifecycle workloads reach its emitter and host observation mutexes. The
diagnostic drivers install the detector before invoking the ordinary async test entry points,
which then construct their runtimes and fixtures. The
inventory records the fake ingestor's observation locks separately as unreached by those
workloads; ordinary and Shuttle ingestor tests do not establish a Deloxide result for them.

`RuntimeInner::emitter_readiness` is a cold lifetime registry keyed by the existing emitter identity.
Installation inserts a fresh `Arc<AtomicBool>`, host callbacks store only that instance's scalar
readiness, and task registration removes it only by pointer identity. Inspection loads the scalar
with relaxed ordering; it publishes no other data, admits no work and supplies no wakeup. Pending
failure status has a separate owner. A retiring handle cannot update or remove its replacement.

## Outward TLS Snapshot Capture

`nervix-tls` publishes cipher suites and key-exchange groups together through one node-owned
`ArcSwap`. Each client/server template holds one bounded cache behind a blocking mutex: at most one
applied algorithm snapshot and one resolved configuration. A capture loads the pair once and reuses
its original template without locking or cloning the configuration when its provider is still
current. Otherwise it reuses a matching cache entry, or
replaces it with a complete configuration retaining that template's trust,
identity, ALPN, versions and resumption. The resolved configuration has no resolver, preventing a
cache/template ownership cycle. Cloning a template creates an independent empty cache.
New connections can open during ordinary connector execution. The capture's bounded execution
contract is keyed by one configuration template: one cache entry and one synchronous configuration
clone, with no guard held across an await.

The production-owner Shuttle check
`shuttle_tests::shuttle_capture_racing_publication_keeps_one_complete_pair_and_the_retained_snapshot`
orders capture against publication and cache replacement. It asserts coherent pairs, new-policy
capture after installation, and immutable retained snapshots. It does not claim ArcSwap's internal
memory ordering, reference-count ordering, cryptographic correctness or network scheduling. The
focused canonical runner is `just test-outward-tls-publication`; full CI retains the complete Shuttle
inventory. The cache mutex's diagnostic applicability and unrun scope are recorded in the Deloxide
inventory. Public one-/three-node scenarios use real native/console/HTTPS and shared HTTP connector
handshakes, including retained traffic and dynamic certificate rebinding.

The main session opening publishes one immutable value through the native request body's opening
oneshot. Its source stays unpolled until publication, and ending the publication cancels the body.
Upload and restore companions offer the five captured bounds with their authenticated request and
start their maintained tonic encoders immediately. The server checks the complete offer before
polling input; a changed-bounds refusal carries the current values and admits no archive input.
The caller retries that same identity with the current bounds while retaining any earlier admission
uncertainty. This preserves streaming overlap without an extra negotiation round trip. Maintained
tonic encoders and decoders retain the installed value without a recurring settings lock. The existing event-queue owner installs subscription byte budgets at generation
start under its existing lock, using the client's two configured retention counts and the
announced frame size. Overflow of the derived byte arithmetic fails before taking that lock or
replacing the current generation. Its map access frequency and per-subscription overflow rules stay
with that owner. Producer-link owner answers publish `LinkOpened` into the bounded queue before
the link is exposed, so a concurrent idle heartbeat or receiver close cannot put an ordinary event
before the opening. Registered Shuttle checks exercise those production publication owners;
peer-cadence lifetime is also covered by the mixed-node public scenario.

Captured-backup section reads resolve one batch bound from the immutable execution bulk quantum
and pool capacity at stream creation. It is capped at half that pool, so the next read can coexist
with the preceding charged transport buffer. This derivation takes no admission snapshot, adds no
map access or lock, and retains the default 1 MiB read.

## Captured Remote Acknowledgement Timing

A remote delivery retains one coherent committed timing group. Its sender's correlation rows,
the receiver's watches and admission progress reports all use that captured group. Applying a new
parameter revision does not mix its report cadence with an earlier delivery's admission bound.
The registry keeps policy once per delivery in its existing row allocation. The node's total pays
for one row-width policy header per live delivery, plus every retained row and its receiver name;
the header is returned with the final record. Unused correlation positions contain no timing
state, row width is checked at compile time and the allocation count stays unchanged.

Each delivery schedules its next sweep from the sweep that actually ran. A late sweep increments
its admission counters once, so a stalled node cannot manufacture a passed admission bound; an
admitted share counts nothing and follows only its receiver run. The sweeper registers for
new work before scanning, yields after each scan and waits for the earliest retained deadline or a
new registration. Admission reports stay multiplexed in the connection's retained future owner;
a slow cohort cannot hold up a different cohort's report. Terminal delivery does not stay retained
by an outstanding report's weak handle.

[Node Settings](node-settings.md#data-plane-runtime-policy-and-capacity) owns the complete timing
relationships. Focused owner tests and the registered Shuttle policy-cohort check cover retained
admission bounds and skipped late ticks alongside the report/terminal/sweep races.

## HTTP Input And Connection Ownership

Public connection leases are owned by the socket I/O wrapper and survive HTTP upgrade. Idle
expiry observes read and write progress; completed connection tasks are reaped during service.
The HTTP/1 body collector and its plaintext I/O owner share only a bounded allocation-accounting
ledger behind one selected blocking mutex. It stores one read range, an aggregate executor
reservation, an optional typed refusal and, while a read waits for room for an allocation its
charge does not cover yet, that read's pending charge; no records, ACKs or graph state are shared
there. The read polls its pending charge under the lock without blocking and returns pending until
the class grants it, so the lock is never held over I/O, a wait, a copy or graph dispatch. Its input
guard releases the charge, and drops a pending one with its place in the class's queue, on
cancellation/refusal, or transfers it to the exclusively owned assembled body. Multi-frame
assembly keeps its reservation through the cooperative copy that grows the body. The registered production-owner Shuttle check explores allocation observation racing input cancellation
and verifies that the entire charge returns. This adds no concurrent map and changes no concurrent-map ledger entry.
