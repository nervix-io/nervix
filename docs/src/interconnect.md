# Cluster Interconnect

*Plexus, the Nervix graph definition language.*

The cluster interconnect is the authenticated transport between Nervix nodes. It carries cluster
membership, consensus traffic, control-plane requests, domain-clock progress, relay batches,
replicated runtime state, resources, and snapshots. It is present on every live node and remains
available through leader changes, placement changes, elections, and recovery.

The interconnect owns peer authentication, transport connections, wire framing, traffic isolation,
bounded decoding, deadlines, and the delivery protocol for remote relay batches. The operation that
uses it still owns the meaning of a request, the state it changes, and any durable recovery policy.
In particular, a transport response is not automatically a statement that runtime work completed.
Relay delivery exposes separate receipt, admission, and downstream-completion boundaries so callers
can distinguish those outcomes.

For a transaction, a timed-out remote gate response may mean that engagement happened. The
control plane retains that uncertainty and any later recovery scope in the impact report;
[Transaction Quiescence And Impact Inspection](./transaction-quiescence.md) defines those
outcomes. This chapter owns the transport deadline and failure signal.

[Errors And Diagnostics](./errors-and-diagnostics.md) explains how local typed reports and remote
failure classes reach their callers and public edges. This chapter owns their wire representation
and transport failure semantics.

Clients never use this transport. [Client Session Protocol](./client-session-protocol.md) owns the
public client boundary: its listeners, authentication, FlatBuffers frames, request correlation,
command dispositions, and client recovery. The interconnect carries only node-to-node traffic,
including the subscription fan-out that feeds a client's Row frames.

Source-local compiler contracts distinguish peer/slot installation from recurring stream,
frame, admission and acknowledgement operations. Retained admission records and placement progress
name their bounded protocol key and transition bound. Transport selection reads immutable target
and connection publications. Delivery generations own remote ACK rows; authenticated peer owners
own relay protocol collections under short, peer-scoped transition guards.
A retained slot admits one worker through an atomic claim; established operations read that claim. The compiler's
contracts do not establish wire delivery or concurrency guarantees; those remain the protocols
and checks described here. [Data-Plane Concurrency](./data-plane-concurrency.md#source-contracts)
owns the compiler authoring contract.

## Simulation Boundary

The transport also runs, unchanged, inside a seeded Turmoil network simulation. That simulation is a
test harness outside product ownership, and
[Deterministic Interconnect Simulation](./interconnect-simulation.md) owns it: its build mode, the
fault model, supervision, replay and failure records, the scenario matrix, the commands and CI
budget, and the limits of what it establishes. [Execution Primitives](./execution-primitives.md)
owns the backend and target selection that make those seams build consistently across the
dependency graph. The interconnect owns only the seams the simulation plugs into. Each seam has
one production behavior, which is what every node uses:

- **Sockets and name resolution.** The TCP listener and outbound streams are the sockets of the
  primitive boundary, `nervix_primitives::net`, which are Tokio's operating-system sockets, and
  peer names resolve through the node's own resolver, described in
  [Peer Name Resolution](#peer-name-resolution). In the dedicated `turmoil` test build the boundary
  selects Turmoil's simulated TCP and the node resolver answers from the simulated DNS table.
  TLS, HTTP/2, the envelope codec and Arrow IPC run above those sockets through the same owners.
- **Certificate time.** Each credential bundle carries the one UTC clock its certificates are judged
  by, as described in [Peer Identity And Authentication](#peer-identity-and-authentication).
  A whole-node simulation uses the UTC clock of its simulated host. Production bundles use the
  system clock.
- **Identity entropy.** The process epoch and relay grant identifiers are drawn from the transport's
  configured entropy, which in production takes AWS-LC's secure random values through
  `nervix-crypto` ([Digests And Randomness](cryptography.md#digests-and-randomness)). A simulation
  supplies its deterministic callback through the same seam.
- **Deadlines.** Every transport deadline is an instant of the boundary's clock,
  `nervix_primitives::time`, whose timers are Tokio's, so it follows the clock of the runtime it
  runs on: connection setup, the liveness pings and probes, a caller's exchange deadline, reconnect
  backoff, relay grant lifetimes, and certificate expiry.
- **CPU work.** Encoding and decoding run through `nervix-execution`: inline when the job's charge
  is at most 64 KiB, and otherwise behind the data-path semaphore, whose admitted job runs through
  the boundary's CPU mechanism. In the Turmoil build that job runs on the simulated scheduler, under
  the same admission, charge and cancellation policy.

The transport's concurrent maps use per-process hash seeds. Where a walk over one of them causes
effects, the walk runs in the key's semantic order instead of map order: retiring removed or
departed peer targets, cancelling a node's or every connection slot, re-establishing preconnected
slots after a credential replacement, and sending relay progress reports. Walks that only count,
take a maximum, or remove entries independently of one another keep map order, because it cannot
change their result.

The Shuttle and Turmoil scheduler modes cannot be selected together; that build fails to compile
with a diagnostic naming both. The normal runtime dependency graph contains neither.

## Listener And Peer Topology

Each node exposes one TCP listener for all node-to-node traffic. Its accept owner waits the node's
positive `listener-accept-retry-delay` after a node-local failure such as descriptor exhaustion;
connection-local failures retry immediately. Admission shutdown cancels the pause. The setting's
default, validation and committed publication are shared with the public listener
[Listener Bounds](node-settings.md#listener-bounds). Every accepted connection uses
mutually authenticated TLS 1.3 and HTTP/2. The listener is independent of Raft leadership and graph
placement, so every live node can receive every class of interconnect operation. TLS provides
confidentiality and integrity as well as peer authentication.

The provider comes from `nervix-crypto`, independently of the outward TLS process default. Both
builds use TLS 1.3 with AES-256-GCM/SHA-384 and AES-128-GCM/SHA-256. The ordinary build offers
P-256, P-384 and X25519MLKEM768 in the pinned provider's order. A FIPS build requires the
X25519MLKEM768 hybrid exchange and requires ML-DSA-65 for the certificates and the signatures
both peers make during the handshake. Each client/server bundle checks its policy at construction
and retains the typed cause of any refusal. A peer offering only ChaCha20 or standalone X25519
fails the TLS handshake in either build.

The fixed policy applies before a node joins and the cluster can supply settings. Outward
session and connector TLS follow the committed [outward policy](cryptography.md#outward-tls-policy).
[Cryptography](cryptography.md#interconnect-tls) owns the algorithm classification. See [FIPS
interconnect credentials](#fips-interconnect-credentials) for preparing an existing cluster.

Cluster discovery supplies the current node identity, incarnation, and advertised endpoint for each
peer. A bootstrap seed, configured or recovered, is the exception: the initiating node knows the
endpoint before it knows the remote node identifier, then obtains and authenticates that identifier
from the peer certificate. Once discovered, a peer is addressed by its authenticated identity
rather than by an unverified endpoint claim.

On restart, the node also uses the peer endpoints in its recovered Raft membership as gossip seeds,
excluding its own endpoint. These are contact hints, not current discovery advertisements: the
bootstrap exchange authenticates the answering node, and gossip then replaces the hint with that
node's current incarnation and advertised endpoint. Each recovered seed carries the member it was
recorded for, so a node of another cluster answering there under another name is a stale route
rather than a refusal, as [The Join Contract](#the-join-contract) describes. This lets a former
bootstrap node contact
survivors even when its deployment has no configured bootstrap host. A node with recovered peer
endpoints can also start when its configured bootstrap host does not resolve: it logs that lookup
failure and contacts the peers whose recovered endpoints do resolve.

A peer advertises three endpoints independently: its interconnect endpoint as a host and port, and
its client and web-console endpoints as URLs. Discovery converges field by field, so each one is
either available, meaning the peer has published a value this node accepts, or unavailable. An
advertisement that has not arrived yet and one this node cannot read are the same unavailable state,
carry no reason, and are replaced by whatever a later round publishes. An unavailable endpoint is
never filled in from a default, another field, or an earlier value, so no consumer can rebuild an
address the peer has not advertised.

Discovery also carries whether the advertised process incarnation has begun terminating. That state
belongs to the incarnation rather than the stable node identifier: it keeps the process available to
finish existing ownership handoffs and consensus work, but removes it from new placement
destinations. A restarted process has a new incarnation and does not inherit the advertisement.

The failure detector retains dead process identities separately from the live peer view. Explicit
Raft member removal uses the newest observed live or dead identity to fence the stopped process;
dead identities alone never make a peer eligible for membership admission. Runtime availability can
retain an already established health target while gossip liveness lapses, as described below.
Placement reads neither: it counts on a member until the leader records its run lost, as
[Judging A Run Lost](#judging-a-run-lost) describes, or the member reports that it
[runs no graph](./control-plane.md#a-node-that-runs-no-graph).
Explicit member removal is checked against the mutation owner's effective availability, including
that retained health target. Gossip absence can precede effective unavailability. Removal
qualification establishes the target on both surviving voters and observes effective unavailability
through each public membership warning before issuing the mutation, so either voter can own the
leader's check. The warning uses the effective availability snapshot, while gossip visibility is
reported separately. Its reason names application health when that owner excludes the peer, or
Chitchat when gossip excludes it after the retained health observation has aged out.

Connections are directed. Both nodes in a pair build their own outbound connections because some
operations, including relay acknowledgements and cluster events, travel back over the receiver's
outbound management connection. A single connection never changes traffic class after it has been
bound.

The standard pool layout is:

| Pool | Primary traffic | Outbound connections per peer | Streams per connection | Readiness |
| --- | --- | ---: | ---: | --- |
| Management | Membership, health, consensus control, clock progress, relay progress and outcomes | 1 | 64 | Preconnected |
| Commands | Control-plane and runtime requests | 1 | 133 | Preconnected |
| Replication | Consensus log entries, runtime-state descriptions and acknowledgements, ownership handoff control | 1 | 8 | Preconnected |
| Relay | Arrow record batches | 2 | 64 each | Preconnected |
| Bulk | Resources, runtime checkpoints and snapshots, consensus snapshots | 1 | 4 | On demand |

A peer is transport-ready only after all five preconnected outbound connections are live. Bulk
traffic does not delay readiness; its connection is opened when needed. The two relay connections
allow unrelated relay channels to make progress independently while preserving ordering within each
logical channel.

A node keeps this layout for every peer it has, and no count limits the peers: every member must
reach every other member, so a node dials every peer the application publishes and accepts the
connections of every peer that authenticates. Each peer has six serving connection slots in each
direction, the five preconnected slots plus the on-demand bulk slot. Each slot can also hold one
draining predecessor during replacement, for at most twelve bound connections per direction.
A node performs at most `--interconnect-concurrent-handshakes` connection handshakes at once, 32 by
default. [Node Settings](node-settings.md) owns these options.

## Peer Name Resolution

A node resolves every host name the interconnect dials through the node's resolver.
[Name Resolution](./name-resolution.md) owns that resolver: its configuration options, the order in
which it answers literal addresses, hosts-file names and DNS names, its cache and TTL bounds, its
limit on concurrent lookups, its failures, and what it does not implement of the operating system's
name service. This section describes where and when the interconnect asks it, and what a failed
lookup means for a peer.

### Where The Interconnect Resolves

At startup a node resolves its own advertised interconnect endpoint, whose first address becomes
its gossip identity address, and its configured bootstrap endpoint, every address of which becomes a
gossip seed. Each lookup has the connection setup timeout, five seconds. Failure to resolve the
node's own endpoint fails startup with `failed to start cluster membership`. A configured bootstrap
endpoint must resolve when the node has no recovered Raft peer endpoints; otherwise its lookup
failure is logged at `warn` and skipped. An invalid configured bootstrap endpoint still fails
startup. The node also resolves the recovered Raft members' advertised endpoints in parallel. Their
successful answers become additional gossip seeds; an unavailable recovered endpoint is logged at
`warn` and skipped so it does not prevent the node from starting or using another reachable member.
These startup answers are not looked up again:
gossip keeps dialling the seed addresses they produced, and the gossip identity address stays the
one resolved at startup. Once gossip discovers a live peer, the interconnect replaces the recovery
hint with that peer's current advertised endpoint.

A discovered peer is registered at the interconnect endpoint it advertised, and every attempt to
open one of its pool connections resolves that endpoint again, inside the attempt's connection setup
deadline. The attempt dials the resolved addresses in order, giving each an equal share of the time
that remains, so an address that refuses or never answers leaves time for the next one. The
operation budget and ordered address-attempt policy are owned by `nervix-dns` and shared with
outbound connector transports; an attempt's lookup may take the whole of its deadline, and
interconnect retains its socket and peer failure classification.
The first address that accepts carries the TLS handshake, HTTP/2 and the connection hello, inside
the same deadline; a failure there fails the attempt. After a failed attempt the slot can also dial
the address its peer announced, as [When A Peer's Name Does Not Lead To
It](#when-a-peers-name-does-not-lead-to-it) describes. The advertised host stays the TLS server
name, which the peer's certificate must name, and the authority of every request on the connection;
a literal IPv6 host is written in brackets there. A bootstrap exchange is the one exception: it
dials the exact seed address it was given, and the node it authenticates is dialled there until
discovery publishes the node's own endpoint.

Pool connections are keyed by the advertised endpoint rather than by an address, so a changed answer
or an expired TTL never retires an established connection. Only the next connection attempt, after
a connection ends, uses the new answer once the resolver's cached one has expired. A changed
advertised host or port is a different endpoint and retires the old one, as described in
[Connection And Credential Lifecycle](#connection-and-credential-lifecycle).

The connection setup deadline bounds each lookup, and the pool slot's retry back-off, described
in [Connection And Credential Lifecycle](#connection-and-credential-lifecycle), is the only retry
around it, so DNS retries never multiply the transport's own. A failed lookup is a connection setup failure: the slot retries with its
backoff, the attempt is counted with reason `resolution` in
`nervix_interconnect_connection_failures_total`, and the failure is logged at `debug` as
`interconnect pool connection failed` with the peer's node, endpoint, pool class and slot. Only
outbound pool connections are counted; the startup lookups and the bootstrap exchange are not. A
peer whose name does not resolve stays a health target. Unless it is reached at the address it
announced, its probes fail as they would for a peer that cannot be reached.

### When A Peer's Name Does Not Lead To It

A peer can run while its name leads somewhere else. A node that asked for the name just before the
peer's container existed was told that there is no such name, and a node that knew the peer before
it moved was given the address the peer has left, where nobody or another server may answer now.
The resolver keeps such an answer for its TTL, and a name server on the way can keep it too. So a
pool slot has a second way to its peer: the address the peer announced.

A node names its gossip identity address, the first address its own advertised endpoint resolved to
as it started, in every gossip exchange it opens. The node that receives the exchange has
authenticated its sender, and notes the address for the sender's endpoint. It also notes the address
gossip lists for the peer's newest live run. In a large cluster it can take a restarted peer longer
to open an exchange with a given node than it takes the other members to pass on where the peer runs
now. They can pass on an earlier run too, so a node tells the runs apart:

- What the peer says itself always counts.
- An address gossip lists counts for a later run than the one gossip listed before.
- An address the peer said itself stands until gossip lists a run there. After that it gives way to
  a later run, and to no other.

The name has the first dial of every connection, and is dialled exactly as if there were no second
way: with the same questions to the name servers, setup deadline, retry back-off and failure
reasons. Once an attempt by name has failed without trying the announced address, the slot dials
that address beside the name, for as long as membership holds the peer live:

- A dial to the announced address is a connection attempt of its own, with a whole connection setup
  deadline and without a lookup. It checks the peer's certificate, node identity and hello against
  the same endpoint as a dial by name. An address that belongs to another server by now costs
  failed dials, and that server is never taken for the peer.
- The first dial that sets a connection up ends the other. When that was the one to the announced
  address, the slot logs it at `info`, with the peer's node, endpoint and address, the pool class and
  the slot: `reached a peer at the address announced for it, because its advertised name did not lead
  to it`.
- Failed dials to the announced address pause on a retry back-off of their own. When another address
  is announced meanwhile, it is dialled at once, in place of the earlier one, and its pauses start
  from the first delay.
- Failed dials of both ways are counted in `nervix_interconnect_connection_failures_total` and
  logged at `debug`, each with its own reason, so a name that does not resolve goes on being counted
  with reason `resolution`.

A committed member that is not live is dialled by its name alone. It keeps its target for as long
as it is a member, and its last address may belong to somebody else by then. So a node that was cut
off from all the others for so long that neither side holds the other live comes back by name only:
while no name leads from one side to the other, they stay apart.

A node holds what a peer announced in memory only, with the peer's registration. New credentials
keep it, and so does every health round that goes on dialling the peer. A peer registered at another
endpoint starts without one. A node that is no member yet keeps its registration only once gossip
lists its endpoint: until then every health round drops it, and the node's next exchange registers
it anew.

A name server that never answers takes an attempt's whole setup deadline, five seconds by default,
so only then does the announced address have its first dial. A node whose own hosts file sends its
advertised name to a loopback address, as some distributions do with `127.0.1.1`, announces an
address no other node can use, and is reached by its name alone.

## Peer Identity And Authentication

Every node certificate is signed by the configured cluster CA and supports both the TLS client and
server roles. It contains exactly one canonical identity URI:

```text
nervix://cluster/<cluster-id>/node/<node-id>
```

The certificate also contains a DNS or IP subject alternative name for the node's advertised
endpoint. A node checks its own credentials as its peers will check them before it uses them, at
startup and before every replacement, and in the ordinary and FIPS builds alike. It refuses them
unless all of the following hold:

- the private key matches the node certificate
- the certificate names the node's own cluster identifier, node identifier and advertised endpoint
- the certificate is inside its validity period by the bundle's certificate clock
- the certificate reaches one of the anchors in its own CA file through the intermediates that
  follow it in the certificate file, for both the TLS client and the TLS server role, with every
  certificate on that path valid, permitted for its purpose and signed with an algorithm the
  build's interconnect policy permits

A refusal is typed. It names the role and the category of a path that does not verify, such as an
issuer no anchor in the CA file vouches for, an expired intermediate or a missing purpose, and never
a certificate's or key's bytes or a file path. A node refused at startup does not start. A refused
replacement leaves the node's working credentials, connections and published trust root as they
were. A CA file that does not hold the issuer of the node's own certificate is therefore refused
even when the certificate and key match. A trust-anchor change first adds the new anchor beside
the old one, then replaces each node's certificate and key, and removes the old anchor last.

A remote connection is accepted only when all of the following are true:

- its certificate chains to the configured cluster CA
- its identity URI names the same cluster; a certificate that names another one is refused as a
  cluster-identity mismatch, as [The Join Contract](#the-join-contract) describes, unless it answers
  at an endpoint recorded for a member it does not name, which is a stale route
- its node identifier is the expected peer identifier, once that identifier is known
- its endpoint subject alternative name matches the advertised endpoint being contacted
- its certificate is currently valid
- TLS negotiates the `h2` application protocol

"Currently valid" is judged by the UTC clock of the local credential bundle. Production bundles use
the process wall clock. Rustls verification on both sides of the handshake and the transport's own
validity and expiry checks read that one clock, so they cannot disagree about a certificate.

The first HTTP/2 exchange binds the connection to its authenticated node, traffic class, advertised
endpoint, current process epoch, and the dialing node's prerequisite record, which carries the
wire-contract fingerprint. The receiver cross-checks those claims against the TLS identity and the
connection slot it is accepting, and judges the record as [The Join Contract](#the-join-contract)
describes. This prevents a valid peer from relabeling a connection as a different node or traffic
class.

Three identities serve different purposes:

- The certificate node identifier is the stable authenticated identity of a node.
- The discovery incarnation and endpoint generation identify the current cluster presence and
  advertised address of that node. The incarnation also names the run of a node that registered a
  relay admission or record acknowledgement, as
  [Acknowledgement Registrations](#acknowledgement-registrations) describes.
- The process epoch identifies one running interconnect process and fences in-memory delivery state
  across restarts. It is drawn from the transport's entropy when the transport binds, which in
  production is the operating system's secure random source.

Replacing an endpoint, restarting a process, and rotating a certificate therefore have distinct
meanings even when the stable node identifier does not change.

Coordination operations use a typed identity composed of the authenticated coordinator node, its
current process epoch, and a process-local sequence. The sequence begins independently in every
process; the node and process epoch make equal sequence values distinct across concurrent leaders
and restarts. For every coordination request, the receiver verifies the node and process epoch
against the bound connection before the application handler can observe the request or open a
coordinated response stream. A process
therefore cannot issue or replay an identity that belongs to another node or to an earlier run of
the same node.

Entity-gate engagement binds that identity to one canonical domain, relay set, affected-entity set,
and purpose. A retry succeeds only for the same identity and complete scope; using the identity for
a different scope is rejected. The one exception is a planned move's hold, which engages in phases:
an engagement whose scope includes the hold's whole scope extends it by the relays and units it
adds, and a repeated engagement of a phase the hold already covers observes it. Drain questions and
release name the same hold, so a delayed message from another coordinator or process incarnation
cannot observe or remove it. Planned ownership-handoff capture, preparation, confirmation, activation, and discard also carry this
identity. Prepared handoff state persists it in the sole current stored shape and checks it again
before activation or cleanup after a restart. The handoff's committed schedule-transition ID still
names the schedule change; it does not authorize coordination traffic.

A model alteration that includes an ingestor and shared downstream relay uses two entity-gate
operations. An intake-only scope, with no relay gates, first suspends the affected ingestors on
every node and drains their admitted work. The full subgraph operation then engages before that
intake operation is released. Each operation has its own authenticated coordination identity and
exact scope, and both use the same alteration deadline. Status, retries, receiver-owned release,
and lease expiry retain the normal identity checks throughout this overlap. The coordinator does
not change an existing operation's scope to advance the drain.

A coordinated WASM guest-state reset uses the same authenticated coordination identity and adds its
typed reset scope to the entity-gate purpose. Engagement publishes a branch-selective relay fence:
one concrete fingerprint, the explicit unparametrized instance, or all branches. A retry must
match the complete domain, relay and entity set, purpose, and scope. It cannot widen a one-branch
hold or release another reset's hold.

An operator's Plexus reset enters through the ordinary typed session command protocol and ordered
transaction planner. The transaction step retains the command execution reference and exact scope;
the leader uses that reference when invoking this same coordinator request. A reconnect or a new
leader resumes the recorded step with the same identity. No separate public reset wire request or
JSON command path is introduced.

The management pool carries one typed coordinator request, which a node sends to the leader for a
reset that starts outside the ordered transaction path, such as a guest's request for a new lifetime
of its own branch. It carries the stable execution reference and exact reset target to the leader,
which runs the single control-plane operation. Its lower-level runtime requests have three actions.
`Prepare` reaches only the scheduled processor owner and creates fresh guest state while retaining
enough stopped branch state to abort before publication. `ActivateCommittedSchedule` reaches every
gate participant, the replicas before the owner, and applies the committed schedule there unless the
node's own runtime applicator was faster. It applies what the receiver's own copy of the cluster state
holds, so the leader sends it to the owner only once the owner's [application
progress](#application-progress) shows the committed revision, and not at all when the gate opens
before that. This ordered activation does not join the ordinary cluster-wide runtime-revision barrier:
an owner that cannot start its fresh guests is the node that would keep that barrier incomplete. The background runtime applicator still owns the node's prepared
and ready revision observations. `Abort` is valid only before publication and restores the retained
branch tasks. Responses carry the complete classified failure chain. A transport success proves only
that the receiver performed the requested action; the Raft-backed `Publishing` and `Ready` schedule
phases remain the durability and usability boundaries.

The coordinator retains a runtime reply's typed failure beneath the context of its action:
unpublished preparation, abort, or committed preparation/activation. The owner's complete cause
therefore reaches the command diagnostic, including a selected branch that has no active
execution. A transport failure uses the same action context; it does not by itself establish that
a reset generation was published.

One more management request belongs to the same operation. A processor that declares
`ON REJECTED STATE RESET` raises a refused guest-state lifetime from the node that owns the branch,
and that node forwards it to the current leader as a typed recovery request naming the domain, the
processor, the refused branch or the explicit unparametrized instance, the generation whose snapshot was
refused, and which of the two guest verdicts it gave. It carries no reset reference: the leader
derives one from that identity, so a request that is retried, forwarded again after a leadership
change, or raised by a new owner drives the very same coordinated reset instead of a second one. A
leader that finds the branch already past the reported generation answers that the lifetime is gone
rather than resetting the one that replaced it. The response carries the classified failure chain
and is not itself the durability boundary; the recovery's spent attempt and the reset's schedule
phases are.

The coordinator records every destination as an attempted participant before sending its prepare
request. A timeout, cancellation, or missing response after the destination persisted the request
therefore remains explicit cleanup work. A participant that refuses capture, preparation, forced
recovery preparation, confirmation, activation, or reconciliation answers with a rejection whose
text is its complete failure chain rather than only the outermost failure, so the coordinator
reports, for example, a destination WASM guest's classified restore failure with its stage, branch,
module, and saved state revision. A destination whose own process incarnation has advertised that
it is terminating refuses a planned-handoff preparation, and the destination confirmation of a move
it prepared before it began terminating, before it validates the request, with
`destination node '<node_id>' is terminating`: the coordinator plans from its gossip view, which can
still list a stopping peer as eligible, while the destination's own advertisement is authoritative.
No message discards a planned move's preparation or reconciles preparations after a leader
change: each node keeps or drops what a move left on it by the move's record alone, as [Control
Plane](./control-plane.md#planned-ownership-handoffs-and-failover) sets out. A destination keeps
the copy it prepared while its applied record holds the move, across its own restarts, and discards
it once it applies a revision whose record no longer holds the move; a delayed step of one move
therefore never removes a copy another move prepared. A move's hold is kept for its step, so a
later move's hold over the same unit lasts beside an earlier one until that one's end ends it, and a
destination's preparation checks only its own move's hold.

A release, a handoff confirmation and the discard of a preparation that fail on the way are sent
again the same way, each to one node. A request to a node the live set no longer lists waits until
the node is live again, and committed membership dropping the node ends it: a node that left the
cluster holds no gate and no preparation a request could end. Every such request ends with its
node's answer, with this node's terminal teardown, or, for a confirmation, at the preparation's
deadline; none is sent on a timer. A coordinator that waits for a move's releases waits only for its
available participants. A participant that becomes unavailable while its release waits is released
in the background instead, until it confirms the release or leaves committed membership. A discard
stays owed across its destination's restart, since a restarted destination keeps its durable
preparation. A destination keeps the discard of a forced-recovery preparation until it has observed
the round's leadership. A destination whose state store fails a discard stops at once ([Shutdown
And Recovery](./shutdown.md)), so the discard waits for it to be live again and is sent again then;
an answered failure no later send avoids, such as a damaged stored record, ends the discard with a
warning.

An ownership handoff sends engagement, drain status and release only to the hold's participants:
the live nodes that run part of the moved unit's boundary, as
[Control Plane](./control-plane.md#planned-ownership-handoffs-and-failover) defines them. A slow or
lossy link to any other node therefore takes no part in the handoff's preparation deadline. The
ownership move of a graceful-shutdown drain also asks only the participants whether they have
prepared the published runtime revision before the destination activates, so such a link takes no
part in its activation deadline either. Every other planned handoff activates after the
cluster-wide runtime-revision barrier of the command that moved it.
Ownership-handoff engagement answers after admission is fenced and its force flush is requested.
The coordinator then drains the hold. When the rows of the move can pass between cluster nodes it
takes two steps, and asks every participant each of them at once: first to answer when its share
handed on everything it held, and, once all of them have, to answer when its share settled. Otherwise
it asks for the second step alone. Each participant observes its retained work and requests more
flushes as the work moves. It streams the latest pending counts for timeout diagnostics and
eventually answers drained. The answer to the second step publishes the freeze of the hold the
question names. Capture requires that freeze and the held gate. A question about a planned move's
hold names the move's step, which only that move's leader may ask about.

The [drain exchange](#drain-exchange) carries these questions with every other drain the
coordinator asks the participant about. Each question has an identity of its own and names the hold
it asks about, and the receiver observes only holds already registered for what the question names.

A hold of an ingestor also waits until the ingestor's records are finished, wherever they are. While
a participant's newest counts show outstanding acknowledgements, the coordinator asks each node that
can hold one of those records, participant or not, one more question over the same exchange. It names
the domain and the graph nodes whose rows the node is to deliver, and it stands: the node keeps
delivering until the coordinator withdraws it, and sends neither counts nor an answer. A node answers
it only for the node it sees leading. A question that ends because the node left, restarted or lost
its connection is asked again once the node can answer, and the hold never waits for it. [Control
Plane](./control-plane.md#planned-ownership-handoffs-and-failover) defines which nodes are asked.

The gate's `ENTITY_GATE_DEADLINE` bounds engagement and the drain. A participant that is slow while
it lives costs time. Connection loss can move outstanding questions to the replacement connection
with the same identities. An ownership-handoff engagement that fails on the way is sent again with
its original identity and complete scope, as [Sending A Request Again](#sending-a-request-again)
describes, until the participant answers, leaves the live set or ends the run the engagement
started with, or the deadline passes. A retry observes the existing receiver-owned operation and
lease.

A receiver engages an ownership-handoff hold, and answers its drain status, only for the node it sees
leading. An engagement of a planned move's hold whose leader the receiver does not see leading
waits, once the receiver has applied the move's record: until the receiver sees that node lead,
until the engagement's deadline, when it is refused, or until its sender resets the stream.
The hold's lease first ends at the engagement's deadline, so a delayed engagement nobody
follows up, or one that never drains, ends by itself. The receiver publishes its capture freeze and
takes the hold up when it answers the freezing step. From then on it keeps the hold until release. An
observation racing the deadline either takes the hold up or is refused. A release names the revision
at which what became of the move is settled, or none when
nothing was proposed under the hold. Without one the hold ends at once. With one it ends once the
receiver has applied that revision and runs every held unit where the committed schedule places it: at
once when it already does, and otherwise in the background of the receiver, which answers the release
when it takes it. [The Hold Of A Planned
Move](./control-plane.md#the-hold-of-a-planned-move) defines when a coordinator releases it.

After a receiver admits a new gate engagement or release, a receiver-owned task finishes that state
transition even if the requesting connection disappears. Coordinator loss therefore cannot strand
an operation in a partially engaged state or cancel cleanup after the receiver accepted it. Those
tasks and the task that waits for each lease's end belong to the receiver's runtime. A receiver that
stops ends every lease it holds once its domains have stopped and waits for those tasks, so a lease
its coordinator never released ends with the receiver rather than past its stop, and an engagement
that reaches a receiver whose runtime has stopped fails.

Each receiver lease is a distinct in-memory instance even when an identical request is re-engaged
after release. Its deadline task may remove only that exact instance. An earlier deadline can
therefore neither release nor erase a replacement lease occupying the same logical operation key.

A domain's stop asks its nodes two kinds of question over the [drain exchange](#drain-exchange),
from the leader that owns the stop. A stop drain question names the domain, the committed runtime
revision at which the stop began (`began_at_revision`), and one step of the
stop's drain, and the node's reading is its view of the stopping domain, entity by entity: work in
motion (an ingestor still admitting or [finishing the read it was
in](./data-plane-concurrency.md#when-an-ingestor-has-stopped-admitting), a generator still
producing, work a node holds or a flush releases, batches a relay delivers, records an emitter's
next flush publishes, a publish on the wire, a relay admitting during the view, and, for the whole
domain, acknowledgements on their way to their source) and held work the stop does not wait for
(`REQUIRED WAIT` messages, records an emitter holds for a retry, rows a reorderer or correlator
holds), the force-flush obligations of participants that still take work, and the node's motion: how
many batches its relays admitted and how many acknowledgements set out from it, which the owner
compares across its confirming round. A node that has not applied the stopping record still runs its
intake and reports its ingestors as admitting. A stop report question names the domain and the start
version the stop ended it at; the answer is what the node's teardown cut, with one count of an
entity for each kind, work in motion under the state it was in, or that the node holds no report for
that stop because it restarted or never ran the domain.

A change that drops entities collects what every node discarded with one management-pool request
from the leader that committed it, `entity_drop_report`, carrying the coordinator's identity, which
a node answers only while its sender leads. It names the domain and the runtime revision that
published the drop. The answer is what the node discarded for that domain from that revision on,
entity by entity and by kind; that the node has not applied the revision yet, which the coordinator
asks again until the domain drain timeout passes, the ceiling that bounds each request too; or that
the node holds no report for it because
an earlier run of the node applied it. The coordinator names every node that did not report, has
left or restarted in the statement's answer.

A stopping node moves its own scheduled work with one typed commands-pool request to the current
leader, `stopping_node_drain`. It names no node and carries one of two actions: drain, which cordons
the sender, carries what remains of its shutdown timeout, and moves its scheduled work through planned
ownership handoffs, and release, which clears the cordon that drain set. The leader acts for
the node the authenticated connection belongs
to, so the certificate that admitted the connection is the whole authorization: a node can drain
and uncordon only itself, and no user credential takes part. The answer is completed; unmoved, with
the typed reason the units the drain left did not move (nowhere to move, when no other node could
take any of them, or could have moved); or failed. Each carries the leader's account of the action
for the stopping node's log. The answer can also be not the leader, which leaves the sender to ask
the leader it observes next; a leader that is itself turning off answers so too. A node that does not lead when the request arrives
changes nothing. A leader that loses leadership before completing a drain also answers not the
leader, logs its interrupted report, and preserves any moves already committed. The next leader
plans the remaining moves from the current schedule, within the sender's remaining budget. A
leader that loses its leadership while it writes a release also answers not the leader, because
clearing a cordon again through the next leader is harmless. The leader runs the action in a service
task of its own,
so a drain that has begun finishes, and releases what it holds, even when the sender's deadline
abandons the request first. A request waits for its answer for as long as the leader it asked and
the connection to it live; the sender asks again of the leader it observes next when that leader
answers that it does not lead or liveness ends the request, and what remains of the sender's
shutdown timeout bounds the whole drain it requests. The leader also uses the budget carried by the drain action to bound each unit's gate,
state preparation, and activation waits, leaving a window for later units and the sender's in-place
drain. For a release it is the bound
[Releasing The Drain Cordon](./shutdown.md#releasing-the-drain-cordon) states.
[Topology Cases](./shutdown.md#topology-cases) owns when a node sends it.

### FIPS Interconnect Credentials

Use ML-DSA-65 for the trust anchor, every intermediate, and each node's key and certificate
signature. Issue one leaf per node with the cluster and node identity URI and the endpoint DNS or
IP name that node already uses. Give each leaf the TLS server and client purposes. Provision the
trusted CA certificates in `--interconnect-tls-ca`, the leaf followed by its intermediates in
`--interconnect-tls-cert`, and the matching PKCS #8 PEM key in `--interconnect-tls-key`.

Prepare the new bundles before moving the cluster. For each node, record the public certificate
fingerprints, issuer, validity dates and subject alternative names. Use a verifier with ML-DSA-65
support, such as OpenSSL 3.5, to validate the chain for both `sslserver` and `sslclient`. Use
`-verify_hostname` or `-verify_ip` with the advertised endpoint. Check the algorithm on every
certificate, including the trust anchor, and verify that each leaf matches the corresponding key.
Retain the audit record with the deployment and keep the private keys in their protected files.

When the existing cluster uses a classical trust anchor, prepare a coordinated stop and restart.
Every node must start with the same new trust anchors and its own new certificate and key. Keep
the node names, cluster name and database directories. During a CA change, a node that starts
using a different trust set from its peers will have its new connections refused. After the
restart, check voters and connectivity from the cluster status before returning it to service.

For a renewal under the same CA, install the certificate and key together and then send the node
SIGHUP, which [reloads its files](node-file-reload.md). If the candidate fails
validation, the node keeps the active bundle and logs the refusal. Plan a trust-anchor change across
all nodes, including any that are offline when the other nodes change.

## The Join Contract

Every hello a node dials with carries its prerequisite record: its cluster identity, the
fingerprint of the trust anchors it currently holds, the wire contract it speaks, the largest
command and management event its executor admits, its durability promise, and its Raft heartbeat,
gossip interval and clock-skew tolerance.
[Node Settings](node-settings.md#the-prerequisite-list-is-closed) owns the record and the rule that
judges two of them: every value equal, except the timings, which must stay within a factor of two
of each other.

The accepting node judges the hello's record against its own after it has checked the hello's
identity and before it registers the connection in a pool. It answers either with its own record,
which binds the connection, or with a refusal that names the first prerequisite the two records
disagree on and both values, seen from the accepting node. A refusal reaches the dialing node
before the connection closes: the accepting node starts the connection's graceful shutdown and
keeps it polled while the answer leaves, for at most the connection-setup budget the refusal is
part of. The dialing node judges
an accepted answer's record the same way, so a connection binds only when both nodes accept the
other's record. The judgment is symmetric: reversing two records reverses the mismatch and never
removes it, so both nodes name the same prerequisite. A certificate whose identity URI names another
cluster is the same mismatch, of cluster identity, judged on whichever side reads it, before any
hello is exchanged.

A refusal is `TransportError::RefusedByPeer` on the dialing node and
`TransportError::IncompatiblePeer` on the node that judged it, each naming the peer and the
mismatch from its own side. The accepting node logs
`refused an interconnect peer that cannot run beside this node` at `warn` with the peer, its
address, the prerequisite and the refusal, and the dialing node logs
`an outbound interconnect connection ended in a prerequisite refusal` at `warn`. A refused outbound
pool connection is counted with reason `prerequisite` and reconnects with its slot's backoff like
any other failed attempt; the refusal decides nothing else inside the transport.

A node bootstraps through an endpoint whose node it does not know yet with what it expects to find
there: `BootstrapExpectation::AnyMember` at a bootstrap host an operator named, where any member of
the cluster may answer, and `BootstrapExpectation::RecordedMember` at an endpoint its stored
membership recorded for a member, which may have moved since. At a recorded member's endpoint, a
certificate that names another cluster and a node other than that member is
`TransportError::StaleRoute`, naming the endpoint and the member above the cluster-identity mismatch
it replaces: the endpoint no longer leads to the member, so the attempt refuses no one and leaves
the join progress where it was. A certificate that names the recorded member itself in another
cluster stays a cluster-identity refusal, and so does any certificate of another cluster at a
bootstrap host.

The transport also reports how far its node has come in joining the cluster. That progress starts
as joining and leaves it exactly once, whichever comes first: at the first outbound pool connection
the process completes, naming the peer it joined through, or at the first outbound attempt, a
bootstrap exchange included, that ends in a refusal. A connection a peer dials never moves it, so a
node that has joined never leaves because a newcomer cannot run beside it. The server stops a
joining node whose progress ends in a refusal, as
[Prerequisites At Join](node-settings.md#prerequisites-at-join) describes. Whether the cluster can
run beside a node that has joined through a peer is the leader's verdict on its run, which the
server reads from gossip; the transport judges only the connections it binds.

A joining node bounds its clock skew to each live peer, and to the one it joined through whether
gossip holds it live or not, with the typed `peer_clock` request, every peer at once. The request
uses the management pool's discovery subquota, and it may target a node the requester does not yet
list as live, because a joining node can reach a peer before its gossip has. A probe waits for a
connection that can carry it, and one that fails on the way is sent again until the peer answers,
as [Sending A Request Again](#sending-a-request-again) describes; each send reads the clock around
its own exchange. A probe that ends unanswered is sent again once the topology or the live nodes
change. The answering node
returns its physical clock as time since the Unix epoch, or that its clock reads before the epoch,
and the requester bounds the skew between its own readings before the request left and after the
answer arrived.

## Wire Contract And Payloads

The connection hello carries the position in its traffic class's fixed pool and the dialing
process's binding sequence. The receiver checks the position against the class's slot count.
The current fingerprint covers this binding so both peers follow the same replacement contract.

The current contract includes the free licensing singleton in snapshots. Licensing limits no base
feature, so creation and restore commands capture no domain quota, membership verdicts carry no
quota refusal and committed grace periods protect no member names. These shapes advance the same
fingerprint as every other consensus and prerequisite shape.

The current fingerprint also fences license activation by admitted execution reference, its
recorded effect, signed licensing decisions, retained trust documents, committed licensing time
and transaction refusals projected without executable Models. These consensus request and
snapshot shapes share the contract with emitter instance identities.

It also fences the licensing stop gate: the stop cause a `StopDomain` command carries and a domain
record retains, and the typed `LicensingStop` refusal of a change that would run a domain, the start
of a domain included. It fences the domain start a `START`
command commits on its own, with the start revision its execution records, and transaction commit
plans and step effects that carry no lifecycle step.

The fingerprint also covers the `server back-off:` text of an emitter's dataflow node status and of
an ingestor description: the field an outside system stated its back-off hint in and the wait it
asked for.

The ingestor description carries the connection failure and its misconfiguration status together.
Either node renders the same reason and retry interval on the corresponding inspection lines.

The fingerprint also covers the `DURATION` type: the Models that declare it or write a duration
literal, and the duration values branch keys, relay payloads, materialized records and other
runtime values carry between nodes as signed nanoseconds.

The fingerprint also covers the `DECIMAL` type: the Models that declare it with its precision and
scale, the `Decimal128` and `Decimal256` columns of relay payloads, and the decimal values branch
keys, materialized records and other runtime values carry between nodes as their unscaled integer
with its digits. A receiver refuses a value that holds more digits than its declared precision.

The fingerprint also covers [state change runs](#state-change-runs): the change a run carries with
its condition and the `SET` list of an update, the key-ordered range of branches it visits with
branch-key positions, its end with its counts, failed branches and visited key positions, the branch
tables that a run and its end say the statement had confirmed, with the name of the unit's task that
this holds for, and the start of the holding unit that a claimed key's release names.

The fingerprint also covers the `MEMORY REQUEST` a graph node's Model and the `ALTER` statements a
transaction keeps can carry, the memory planned for each step of a transaction report, and the memory
warnings a command's stored result keeps.

The fingerprint also covers bounded entity labels on configuration Models and the typed label edits
retained in transactions, with their committed acceptance limits. It identifies the combined label,
inferencer-description, state table page, listener-capability, licensing stop-gate, licensing
transition (a quota reduction or a removed capability), node-record and inherited partition-topology
contract; metadata-only edits preserve the execution and state identities those reports observe.

The fingerprint includes the Prometheus endpoint kind and the `PROMETHEUS EXPOSITION EMITTER` entity (including `COUNTER`, `GAUGE`, and `HISTOGRAM` with explicit `BUCKETS`) in archived configuration Models.
It also covers the `SNOWFLAKE CLIENT` with its required `MAX REQUESTS` and the `SNOWFLAKE TABLE EMITTER`
in those Models and in the statements a transaction keeps.
All nodes in a running cluster use one current wire contract. A fixed fingerprint covers the set of
supported operations and their encoded shapes. It is one of the prerequisites every hello carries,
so a node whose fingerprint differs is refused at join as a wire-contract mismatch, and a hello of
another shape fails as a malformed handshake before its record can be judged. There is no version
negotiation or alternate decoding path. A wire-contract change therefore requires a coordinated
cluster stop and start with all nodes on the same version. The contract includes that every request
and answer body declares its length, which its receiver charges before reading any of it, and that a
relay grant request declared longer than its receiver reads is answered with the typed refusal
`RelayGrantRefusal::RowDescriptions`.
The contract includes `InstallClusterIdentity` and the complete validated identity record in Raft
commands and snapshots. Its private key travels only over the authenticated interconnect. Public
identity observation and backup source metadata use their separate public projections.
The current fingerprint includes the conditional orphaned model-pause recovery command, its exact
mutation lease, typed recovery reply and typed mutation-fence and restore-installation conflicts.
It also covers the typed deferral of a topology observation while an admitted transaction has a
step left to commit.
It also covers the typed refusal of a domain change whose vhost claims a hostname that a vhost of
another domain began to serve after the change was planned.
It also covers the node record announcement: the `consensus.announce_node_record` request and the
Raft command that commit a node's capacity claim, detected properties and tags as one record, and
the relay acknowledgement stream: its path, the encoded resolutions it carries (including
delivery-level keepalives via `RemoteAckOutcome::DeliveryAlive`) and the receipts that confirm
them.
That claim carries the size of the volume holding the node's database directory and the open-file
limit of each of the node's databases, and a parameter conflict can carry the typed refusal of a
resource quota above an admitted node's volume or of a node-unavailability timeout that an admitted
node's health-probe interval does not fit. Its listener bounds carry the gRPC listener's HTTP/2
windows, send buffer and reset limits, the HTTP/1 header count and the WebSocket write buffer, and
its operational capabilities carry the web console pacing the node announces to its console
sessions and the node's control-plane cadences, the domain clock's authority retry among them.
The subscription-interest visibility request includes the advertisement version, and its current
wire fingerprint fences that request shape during connection setup. The fingerprint also covers
the opening of a client consumer stream with the largest delivery chunk its serving node announces.
It also covers the node memory observation: the `describe_node_memory` request and the reading
that answers it, the run that took it, what the node's graphs hold and what bounds the room for more
([Node Memory Observation](#node-memory-observation)), the `describe_domain_memory` request with the
domain it names, and the answer that adds to that reading what the domain holds in each physical memory
and what each of its graph nodes holds, with its limits and the buffers of its connector
([Domain Memory Observation](#domain-memory-observation)), the `count_branches` request with the domain it
names, and the answer with the branches of each partition the asked node owns and the epoch it owns
them in ([Live Branch Counts](#live-branch-counts)), the `describe_relay_waits` request with the
domain and the relay it names, and the answer with the waiting senders and the latest waits of each
unit of the relay ([Waiting Senders Of A Relay](#waiting-senders-of-a-relay)), and the
`client_endpoints_awaited` request with the client endpoints it names and the answer that names
those executing ([Awaited Client Endpoints](#awaited-client-endpoints)). It covers the
`materialized_units_awaited` request with the materialized relay units it names, what the asking
node learned of each unit's branches and the answer that names the units that changed
([Awaited Materialized Units](#awaited-materialized-units)), and the `partition_holdings_awaited`
request with the holding units it names, what the asking node learned of each unit's holdings and
its answer ([Awaited Partition Holdings](#awaited-partition-holdings)).
It also covers the `handoff_releases` request with the node and the release it asks about and the
count its asker holds, and the answer, a count or that the named node cannot be followed, each count
with the run of the node that counted ([Following Handoff Releases](#following-handoff-releases)).
It covers the refusal whose subject is a unit that is moving away from the node that runs it, with
the node that has to claim a key from that unit when the question went to another one.

The fingerprint also fences typed PBKDF2-HMAC-SHA-512 credentials in consensus commands and the persisted uniform verification-work count in snapshot metadata. Cost validation occurs during decoding before any authentication work is admitted.

The fingerprint covers endpoint kinds whose WebSockets variant alone carries an optional signaling
reference, both in Models and in queued transaction statements (with `RESET WASM PROCESSOR ... STATE`
removed).
It also covers fixed-width 64-bit counts in Models, transaction commands and records,
and the unit pages of the WASM state page operation. These fields use the vocabulary's `CountAsU64`
adapter and checked native decoding; an unrepresentable count fails decoding. Window processor state has current
runtime-state kind tag `8`, and its bulk snapshot codec validates the `NVXWIN64` frame signature
before decoding histogram delayed-removal bucket indices in the same count representation.

Stateful inferencer checkpoints use branch-local runtime-state kind tag `6`. Their placement
carries both the schema fingerprint and an `InferencerModelFingerprint`; checkpoint descriptions,
catalog pages, fetches and acknowledgements retain that exact identity. The native frame records
the revision, branch incarnation, tensor shapes and float bits. The interconnect moves the opaque
bounded frame through the existing snapshot bulk quota; the inferencer codec validates its shape.
The rows a reorderer branch holds use branch-local runtime-state kind tag `9`. Their placement
carries the fingerprint of the reorderer's input schema and order key, so a reorderer that orders by
another key never opens them, and their bulk snapshot codec validates the `NVXREO64` frame signature
before it reads the route table, the rows and their order.
A deduplicator checkpoint records the incarnation of the branch its keys belong to, which the
deduplicator codec reads, so nodes that exchange one also agree on that shape.
A correlator checkpoint uses branch-local runtime-state kind tag `1`. Its `NVXCORRL` frame records
the revision, the branch incarnation, the waiting rows of both sides as sealed Arrow containers, and
their keys, arrival times and observed materialized values as Arrow sections. A frame without a
branch says that no record waits. The correlator codec validates the whole frame before any record
of it waits again.
The fingerprint also covers how the nodes tell the owner of a parametrizer partition what a branch
[has in motion](#parametrizer-partition-decisions): the `ReadWork` request with the units whose held
rows have to be back and with what the owner says of the branches, the `Finished` request, the
answers to both, the `Ending` request to a node with sessions, the drain decision and the draining
standing of a branch in the owner's table, and the branch incarnation and origin that a relay
payload carries. It covers the pages of that table as well, each with the start of the owner's run.
Checkpoint descriptions, branch catalogs and announcements, fetch requests, replication
acknowledgements, and Kafka offset stream headers carry the committed owner history with the local
revision. Receivers compare the pair in that order and reject a fetch or acknowledgement from a
different history. A larger local number alone cannot make a former owner's copy current.
The current fingerprint also covers the state table page request with the positions, copies and
typed descriptor of its answer, and the count and key catalog requests of a description with the
committed state they were planned by, so checkpoint identity and inspection operations advance as
one wire contract. It also covers the drain
exchange's questions with their progress and answers, among them the drop report's revision bounds
and its answers with the kinds of discarded work, and a stopping node's view with its
acknowledgements on their way, the recorded
runtime publication of each transaction drop step, and the drop report and the stop report a
command's replicated result carries, the stop report with one count of an entity for each kind a
node's teardown cut, the replicated command that calls off or forces through a waiting
operation with the outcome its own record keeps, and the replicated commands that install and
rotate the cluster's continuation secret, together with the `ROTATE CONTINUATION SECRET` statement
the replicated command records keep. The current fingerprint also covers the offer of a branch key by
the unit that holds it outside its partition, the demand by which such a unit has a key claimed that
its own input waits for, and the time at which a holder releases a branch, which can be only while it
is at rest.

Emitter statements exchanged through the control plane use explicit `KEY` expressions and
`PARTITION FROM BRANCH`, and SQS FIFO groups have one expression shape. Elasticsearch data stream
emitters carry a typed stream name and their statement changes on this same control plane. The current
`WIRE_CONTRACT` fingerprint identifies the replicated changes of a domain's schedule, each with
[what it depends on and the Models and unit records it
writes](./consensus-storage-and-replication.md#domain-schedule-records), and that archived Model
layout, including expressions using ordinary `=` and `!=` equality (without `IS [NOT] DISTINCT FROM`), the structured conversion function and its optional written result type and the optional written result type of each JSON value read, the `parametrizer` Model with a required positive branch maximum, rate-limit clauses on NATS subject, Redis pub/sub and WebSocket connection ingestors, the error arms of each route and emitter with the changes an `ALTER` makes to them, an
inferencer's required `WORKING MEMORY` policy, a WASM processor's required `MAX TABLE ELEMENTS`, a
codec's `ISO8601`, `NANOS`, `MICROS`, `MILLIS` and `SECONDS` rules with their rounding words, the
typed `payload` expression scope, the `list_range` call that selects consecutive list items,
the ordered `ON RESPONSE` arms of HTTP poll ingestors and emitters, with the body condition and code
program of each, the `RESPONSE FORMAT` and `MAX RESPONSE SIZE` they read a body in and the required
`ANY` action,
typed state inspection, ingestor read interactions,
corridor/domain-wide placement coverage, pace-only domain configuration, exact partition/instance
relocation selections, ingestor acknowledgement and connector lifecycle observations, and the current
transaction operation and commit-step alternatives, durable licensing rotation/release effects and
consensus commands with their exact request and independent binding records, the engine and
connector host capabilities in each node's incarnation-bound claim (the WASM memory guard and growth
reserve among them), the ordered `RATE LIMIT`
clauses of an ingestor body with their `SET RATE LIMIT` and `DROP RATE LIMIT` alterations, and the
rate-limit hold, hold time, rejection and program rejection counters a `DESCRIBE INGESTOR` answer
carries for a unit whose ingestor writes `RATE LIMIT`. The fingerprint also includes the
`node` expression scope and the `SHOW NODES` statement in the archived vocabulary, an emitter
retry policy's optional `GIVE UP AFTER`, the client emitter description a forwarded consumer
receives with that limit, and the dataflow node status that says whether an emitter's retried
failure is a misconfiguration and how long remains before it gives up its oldest retried unit,
the partition-transition holdings question and its answer with each unit's held, claiming, waiting
and claimed key counts, the four claim requests of a partition transition with the release of one
key, whose answer can name the partition that key was given to before, the forget of several with
its requested local or replica confirmation, catalog entries that distinguish a releasable copy
from a locally removed key still awaiting replica confirmation, the question whether a partition
has got a key that was given to it, and the `ClaimStatus` takeover check
(`PartitionKeyTakeover::Taken`, `Claiming`, or `Absent`) answered from a claimant unit's reads
channel, the
[joint streams](#joint-streams) that two of those requests travel on, with their numbered requests,
withdrawals and answers, the mark of a listed branch checkpoint that its owner waits for, the
`branch_publication` request with the revision a change follows and its answer with the revision a
follower holds, the question by which a follower has its branch table confirmed, with the revision
it holds, and the [drain exchange](#drain-exchange)'s questions of every kind, each step of an
entity gate's drain with the hold it asks about, each step of a paused domain's with the revision
that paused it, the processors whose state its change ends and what a node also reads while the
domain's units rest, each step of a domain stop's with the revision at which the stop began, a
stop's report, each step of a backup cut's, a drop's report, the delivery of the records an
ingestor's hold waits for, a unit's sync with how the node owns the unit and the level it names,
and a unit's copy with its marks, with their readings and answers. It also covers the states a
forced recovery reports it reset, among them those [no replica
keeps](./control-plane.md#what-each-graph-node-keeps), with the `no_replica` cause, in the committed
schedule's ownership transitions and in a destination's answer to the recovery's preparation. The
current domain holdings answer also carries each connector buffer's accounting state, physical
owner, observed owner count and configured quantities in their declared units and scopes. Peers
must match the fingerprint exactly.

Execution-unit identities use an eight-byte rank with four-byte archive alignment. Single and
partition relay grants retain that bounded footprint when other entities declare external
instances. Grant admission charges the exact encoded metadata size, body, decoded batch and
scratch; the unit representation does not add alignment padding to unrelated relay traffic.

Inherited branch keys carry their immutable external coordinate, partition epoch and actual unit
alongside their fields. Direct keys carry their fields without an origin. Fingerprints identify
the fields in either case; claim censuses carry origin witnesses to select the authoritative copy
across retained units. State table page requests and WASM checkpoint inspection and reset targets
retain the concrete unit because hashing inherited key fields cannot locate its state. These shapes
and the atomic partition-topology consensus update share the current wire fingerprint.

Control records use bounded `rkyv` archives. The receiver validates an archive, including its shape
and nesting depth, before exposing it to an operation handler. Encoded and decoded memory is charged
to the traffic class before decoding begins. Unknown operations, a pool mismatch, malformed
archives, and values above the operation limit fail at the transport boundary.

Validation checks an archive's shape. Semantic values such as typed names are checked when the
record is read back, so a record can be refused after part of it was read. The shared archive
reader owns each completed list or fixed-array element while reading the next, and releases the
initialized prefix and the list, boxed, or shared allocation if a later element is refused. A
relay grant request whose acknowledgement registrations include a registrar that is no node's name
is refused with everything already read freed. The operation handler receives no part of that
request.

Control-operation responses preserve a typed failure class and subject across the wire. A receiver
can distinguish a node that rejects ownership, an unavailable subject, a subject that is not ready,
and an operation that ran and failed without parsing display text. Only the final class carries an
operator-facing reason; callers decide retry and relocation from the class and subject. A unit that
answers nothing while a planned move takes it to another node is a subject of its own, which names
the unit and the node that runs it, so a requester can wait for the end of that move.

A refused byte-stream opening carries the same four operation classes in the fixed
`x-nervix-operation-failure` response header. The header's vocabulary is derived from
`RemoteOperationFailure`; the requester binds it to the subject of its typed request. The full
diagnostic remains the bounded error body. Request decoding, execution admission, I/O and encoding
failures carry no operation class, so their status or display text cannot turn them into ordinary
state absence. Successful stream framing, content length and quotas are unchanged. This response-header contract is part of the current wire fingerprint. A changed snapshot
precondition retains its distinct `412` refusal, and the requester describes the owner again. If
that description names no replacement revision, the materialized dependency remains not ready and
follows its declared wait, skip or default policy; a newly published revision is opened in turn,
for as long as the owner keeps replacing it. Neither the description nor an opening has a deadline
of its own: each waits for the owner for as long as the owner lives
([Liveness And Deadlines](#liveness-and-deadlines)). A state checkpoint whose placement its node no
longer serves, as after a WASM state reset replaced its generation, is refused with the same `412`. The
claimant of a moved key then asks for the key's release again ([Claims During A WASM
Reset](data-plane-concurrency.md#claims-during-a-wasm-reset)).

A stream request can name how long it may wait for others at its receiver. The
`x-nervix-stream-wait-nanos` request header carries what is left of that time, in nanoseconds, when
the request is sent, and the receiver counts it from the request's arrival. Waiting for memory to
read the request in uses it up, and so does whatever the request's handler waits for, which learns
the time from its `RequestContext`. A receiver that has nothing to answer with once the time is over
says so with the status `408` and nothing else. That answer takes no memory on either node, so no
full memory class can hold it back, and the requester reports it as `DeadlinePassed`. A receiver
that has something to answer with by then is not cut off. The requester reads the text of a refusal
within the same time, and a refusal whose text finds no room stands without it. The header and the
status are part of the current wire fingerprint. A request that waits for an inbound slot of its
receiver names no time, because the receiver would count it only once the request has the slot.

Relay metadata uses the same validated control encoding, while relay bodies remain Arrow IPC from
the source relay to the destination runtime. Bulk operations transfer opaque byte chunks and let
the owning resource, snapshot, or state protocol interpret the stream.

Before the receiver gives a relay Arrow stream to Arrow's reader, the shared IPC framing owner
checks every message's continuation marker, metadata, declared body and column buffers against the
received bytes. A malformed stream reports `ArrowBodyError::Framing` before the reader can allocate
or slice from an unchecked length. A reader panic on malformed metadata that passes framing is
reported as `ArrowBodyError::Decode`.

The primary payload limits are:

| Payload | Default | Set by |
| --- | ---: | --- |
| Management event | 68 KiB | fixed: the largest gossip exchange, a 65,510-byte Chitchat message with its typed request fields and envelope, with room to spare; every member must bring the same bound to join |
| Command | 1 MiB | fixed |
| Replication batch | 2 MiB | fixed |
| Encoded relay batch | 32 MiB | `--execution-relay-encoded-bytes`, 1/96 of the node's memory at most 32 MiB; a receiver announces `--interconnect-relay-batch-bytes`, which defaults to it; a longer batch of several rows travels in parts, as [Remote Relay Delivery](#remote-relay-delivery) describes |
| Relay grant request, which describes every row of its batch | 32 MiB | `--execution-relay-encoded-bytes` of the sender and of the receiver; a batch with more rows than either describes at once travels in parts, as [Remote Relay Delivery](#remote-relay-delivery) describes |
| Decoded relay batch | 32 MiB | `--execution-relay-decoded-bytes`, 1/96 of the node's memory at most 32 MiB; a receiver announces `--interconnect-relay-decoded-bytes`, which defaults to it |
| Relay decode scratch space | 16 MiB | `--execution-relay-scratch-bytes`, 1/192 of the node's memory at most 16 MiB |
| Bulk transfer chunk | 64 KiB | `--execution-bulk-chunk-bytes`, 64 KiB by default; a receiver announces `--interconnect-bulk-chunk-bytes`, which defaults to it |
| Snapshot section | 8 MiB | fixed |

A sender uses each receiver's announced bound from its committed capabilities, so nodes with
different values interoperate, as [Node Settings](node-settings.md) describes.

A receiver also holds an Arrow body to its own framing before it decodes it. The body is one
canonical IPC stream: every message opens with the continuation marker, and the end-of-stream
marker ends the body. Every length the stream declares must lie within the bytes the body carries:
each message's metadata, its body, and each column buffer inside that body. A body that is framed
otherwise is refused as misframed, so a declared length never sizes an allocation the body does not
back, and a column buffer is never sliced outside its message. The same scan refuses, as
undecodable, a body whose schema declares a field type Nervix does not carry, a dictionary encoding
among them, or whose record batch is compressed or at odds with that schema. It opens every Arrow section of a
sealed snapshot, a checkpoint or a backup archive.

HTTP/2 flow control adds another bound. Each non-bulk stream begins with the
`--interconnect-stream-receive-window` receive window, 64 KiB by default, each non-bulk connection
with the `--interconnect-connection-receive-window`, 256 KiB by default, and request headers are
limited to 16 KiB. A
receiver releases more HTTP/2 credit only as it accepts and accounts for more data. Large streamed
objects can therefore cross the cluster without either endpoint holding the whole object in memory.

A streamed request carries its receiver's positive chunk bound outside the join handshake. The
responder intersects it with that peer's committed claim when available and splits writes to that
chunk limit; the receiver independently rejects a larger frame. This operation bound also permits
a joining node to receive a consensus snapshot before its own claim commits. HTTP/2's actual
stream and connection credit continues to govern progress and backpressure.

A bulk connection grants more, on the side that opened it and receives its responses. Each stream gets the bulk receive window, 1 MiB by default. The connection window holds one
window for each configured transfer slot. A 40 MiB guest save needs 40 round trips with the
default window. The receiver reserves the window and working buffers in Data or the Transfer
Extra before it sends a request. The binding exchange backs its window under its existing setup
deadline. New receive windows leave room in the Transfer Extra for an already-open response to
make progress. A stream reuses its buffer after the reader drops the current chunk.

## Traffic And Resource Isolation

An operation's type fixes its pool, subquota, response type, and deadline policy. Callers do
not select a less restricted pool at the call site. This preserves traffic isolation even when a
busy subsystem issues many requests.

The management connection reserves 18 outbound stream slots across its 9 semantic isolation lanes
(2 slots per lane: 1 active stream and 1 replacement while a replaced or broken stream closes):

| Lane | Subquota | Reserved slots | Traffic carried |
| --- | --- | ---: | --- |
| Shared management | `shared` | 2 | Ordinary management RPCs, key offers, awaited endpoints, and one-way control notices |
| Consensus | `consensus` | 2 | Raft heartbeats, votes, pre-votes, and leadership transfers |
| Discovery | `discovery` | 2 | Gossip and membership discovery exchanges |
| Application liveness | `liveness` | 2 | Application health probes |
| Progress | `progress` | 2 | Application progress reports, revision queries, domain-clock progress, and relay admission status queries |
| Drain exchange | `drain` | 2 | Coordinated domain, stop, drop, and state-change drain duplex stream |
| Runtime and relay admission | `admission` | 2 | Runtime admission reads |
| Relay cancellation | `cancellation` | 2 | Relay cancellations and state-change run stop/release requests |
| Relay acknowledgement stream | `acknowledgements` | 2 | Ordered relay acknowledgement stream ([The Acknowledgement Stream](#the-acknowledgement-stream)) |

Every metadata and RPC lane above carries its operations over a single long-lived [joint
stream](#joint-streams) per peer (or ordered stream for `drain` and `acknowledgements`), so no
hand-picked stream count caps how many requests are in flight on a lane. Flow control and memory
budgets bound what crosses the wire, and each lane's 2 slots come strictly from the contract of one
active stream plus one replacement while the previous closes.

Some commands are answered only after the node that answers them has sent a command of its own. The
Commands connection therefore isolates each dependency tier in its own joint-stream lane (7 lanes,
2 slots each = 14 outbound stream slots total):

| Lane | Subquota | Reserved slots | What its answer may wait for |
| --- | --- | ---: | --- |
| Room for a backup in a node's [staging area](./backup-and-restore-architecture.md#staging-room) | `staging_room` | 2 | Whoever holds that room now: saves, copies, restores and other backups, which may need any command below |
| Claims on a processor's or a relay's state | `state_claim` | 2 | For a processor's release, the branch's last work: room in the next relay for its output, which a reingestor there makes only after its own placement or activity report |
| Forgets after a claim | `state_forget` | 2 | A save on the node that answers |
| Shared commands, among them branch placements, activity reports and a follower's question about its branch table | `shared` | 2 | A claim of the partition's owner on another partition, and what the owner tells its followers |
| Claims of one partition's owner on another partition, and its question whether that one has got a key | `branch_claim` | 2 | What the other partition's owner tells its followers |
| What a partition's owner tells its followers | `branch_publication` | 2 | The pages of the owner's complete table |
| Branch-table pages | `branch_table` | 2 | Nothing |

Apart from the three commands named below, a command waits only for commands further down this
table, never for one of its own kind or above it. Their waits therefore cannot form a circle,
however many
placements are in motion. The save a forget waits for takes part in no circle either: it waits for
its node's own memory and store, never for a command. Each tier has its own joint stream, so no
number of waiting requests in one tier can crowd out requests in another tier or block a second
request of its own tier. The held questions of [Awaited Materialized
Units](#awaited-materialized-units) and [Awaited Partition Holdings](#awaited-partition-holdings)
send no command before they answer: their owners wait only for what their own node announces, so
they share the `shared` commands lane.

Three commands wait for more than that, and none of them can keep a stream from what it waits for:

- A request for a backup's staging room can wait for another backup, which waits for its own room on
  a further node. Every backup asks the nodes in the order of their names, so each of them waits
  only for a node behind those it already has room on, and no circle forms. Because `staging_room`
  is a joint stream, waiting reservations leave the lane open for other backups while they wait.
- A stopping node asks its leader to drain it. The answer comes once the drain has ended, and the
  drain can use every kind of command above. Because `shared` is a joint stream, the waiting drain
  request leaves the lane open for every other shared command while it waits.
- A release of a processor's key waits until the branch's last output has room in the next relay. The
  processor that reads this relay may take no input until a claim of its own is answered, and that
  claim travels on the same `state_claim` lane. Because all releases on that lane share one [joint
  stream](#joint-streams), however many wait there, the next one leaves at once. A domain's graph
  has no loops, so the release of the last processor in a row waits for no other claim. It ends
  first, and the room it makes ends the ones before it.

A processor's unit takes its steps in the order they arrive, so a forget can wait behind a release,
and both can wait for a [planned move](data-plane-concurrency.md#moving-a-parametrizer-partition):
a unit that holds a batch until such a move has ended takes no step before. A forget that something
else waits for therefore travels on `state_claim` beside the releases. A claim waits for one when an
outdated copy of the key must go before its latest state is taken over. Input waits for one when the
unit that is asked to forget a key [keeps older records of the key
back](data-plane-concurrency.md#records-of-one-key-in-two-partitions): once that unit keeps as much
as it may, the processor before it finds no room in the relay between them. The forgets that follow
a claim, for which only the end of the transition waits, travel on their own `state_forget`
joint-stream lane.

Each command lane keeps the Commands payload bound, so large branch-table pages retain the same
page size.

The replication connection reserves 4 outbound stream slots across its 2 lanes (2 slots each: 1
active plus 1 replacement): `append` for the ordered consensus-append duplex stream and `shared` for
the joint stream carrying ownership handoff, forced recovery, and replication-class RPCs.

The bulk connection reserves 4 slots for its 2 joint-stream lanes (`shared` and `snapshot`, 2 slots
each) plus a memory-derived number of `transfer` slots for concurrent streamed bulk transfers
(resource archives, runtime state checkpoints, Kafka offsets, backup section fetches, state table
pages, and WASM inspection streams). The smaller of the node's Transfer ceiling (Data plus
Transfer Extra) and the HTTP/2 connection window limit determines how many receive windows fit.
The slot count also respects the stream semaphore's limit and is at least one. Opening a transfer
still waits for the memory that backs its window. Small typed Bulk and Raft snapshot RPCs have
their own lanes.
Relay bodies and relay grant requests share the Relay pool's capacity (64 streams per connection;
lane-driven relay sizing belongs to Node Memory 16).

A typed request has no node-wide count that could refuse it, whatever its subquota. Every typed
request, one-way control envelope, and relay status or cancellation request travels over its lane's
[joint stream](#joint-streams) for its peer, which holds one stream slot of that lane (plus one
replacement slot while a draining or broken stream closes) and encodes one request and decodes one
answer at a time. Streamed bulk transfers (`transfer`), duplex streams (`drain`, `append`, client
links), and relay transfers lease a stream slot directly on their peer's connection and wait within
their caller's deadline when all slots of that subquota are leased. Every peer brings its own
connections, so a node's capacity for each subquota follows the peers it has, and a slow peer holds
back only the work sent to it. Every admitted operation is counted in flight by direction and
subquota until it resolves.

A [demand for a partition key](data-plane-concurrency.md#records-of-one-key-in-two-partitions) travels
on the `shared` command lane. Its answer waits for nothing: the receiving node answers at once, and
the unit the demand names takes it and claims the key afterwards, on the `state_claim` lane. So
however many keys the units of one node wait for, their demands keep none of those claims from
starting. A demand has the payload bound of a claim, so every key that can be claimed can be
demanded.

An [offer of a partition key](data-plane-concurrency.md#keys-whose-records-never-arrive) travels on
the `shared` management lane until the receiving unit has installed the key or given it up. A node
has one offer under way per domain. The claim it starts uses the command and bulk connection
pools, so held offers never interfere with their own claims. A key whose encoded offer exceeds the
management payload bound is not offered; it moves with its next record.

These isolated lanes mean that ordinary management traffic cannot consume the capacity required to
resolve already-started relay work, replicate consensus leadership, or determine whether a peer is
healthy.

Consensus heartbeats, votes, pre-votes, and leadership transfers use their own `consensus` lane on
the management pool, isolated from both log replication and shared management traffic. The worker
waits for one answer from each follower up to the leader lease (the configured maximum election
timeout), and its interconnect request uses the same full bound. An answer after one heartbeat
interval but before that lease expires can therefore reach Raft; timeout or transport failure still
ends the request. Initial empty replication probes continue to use their shorter soft deadline and
the same typed response on the `consensus` lane.

Leasing an established stream allocates nothing and acquires no shared discovery map. An immutable
persistent target table selects the peer's fixed pool arrays. Each slot retains its cancellation
lifetime, one atomic worker claim and an `ArcSwapOption` containing the current authenticated
connection. A lease retains that exact connection and takes its existing pool/subquota reservation.
Only a first use can win the worker claim, including on-demand bulk. The worker clears its connection
publication on loss and publishes a fresh connection after authenticated reconnect. The cold
connection registry remains available for registration, statistics and exact teardown; predecessor
teardown removes only its own allocation.

Endpoint or TLS replacement cancels the preceding slots before publishing new fixed arrays. Peer
retirement therefore cannot expose a replacement connection through a stale slot. A dial-address
update for an unchanged endpoint preserves slot identity and affects only the next connection
attempt. Such an update retains the fixed arrays' shared owner under its new target wrapper, so a
concurrent peer withdrawal still withdraws that exact pool lifetime. A recreated pool has a distinct
owner, even at the same endpoint, and survives a predecessor's withdrawal. The fixed array scan
retains round-robin selection and each class's existing capacities.

An operation that finds every stream of its class and subquota to a peer leased waits for one to be
released, for as long as the peer lives or until the deadline its caller named. Each peer keeps one
wakeup for each class and subquota, and a released stream wakes a waiter of exactly its own class
and subquota. A single wakeup shared by every waiter could reach one that cannot use the released
slot, while the waiter that can use it slept on. The waiter registers for that wakeup, and for any change of the peer's
connections, before it checks the pools a second time, so a release between its two checks still
wakes it. The wakeups belong to the endpoint's pool, which a new dial of the same endpoint keeps, so
a waiter of a target replaced that way still hears a release of the replacement. An endpoint or
credential replacement builds a new pool, and its connection-change notification wakes every
waiter to check the pools again.

Membership can retire a peer's relay owner while keeping its endpoint available for health
checks. The connection can still carry probes while the peer is absent, and relay transfers and
grant requests ask the slot to refresh its binding. Once a relay needs that binding and
membership lists the peer again, the slot lets existing streams finish and authenticates again
at the retained endpoint.

A connection stops granting stream leases the moment it begins to drain, whether it is retiring or
the transport is shutting down. A lease checks for the drain only after it holds its slot, so it
either returns that slot at once or was granted before the drain began and is one the drain waits
for. The drain completes when every leased slot has returned, or the connection ends.

A connection also stops granting leases once its peer takes no new stream on it. A peer does so when
it replaces its credentials, when the connection's certificate expires, or when it stops: it sends an
HTTP/2 GOAWAY and finishes the streams it already carries. HTTP/2 tells this only to whoever opens a
stream, so the first opening that fails reports it to the connection's slot. The slot dials the next
connection after its usual first pause, while the refused one drains beside it. An answer still owed
on the refused connection can wait for a request that only the next connection can carry, so the slot
never waits for the drain. For the same reason a joint stream checks before each request it sends
whether its connection still takes new streams, and leaves the later requests to a stream on the next
one.

The accepting node binds connections by authenticated peer, traffic class and pool slot. A later
binding from the same peer run can take the serving place while the predecessor finishes every
stream it leased. Both connections keep their own HTTP/2 and stream limits. While both places are
occupied, a further replacement retries on the usual reconnect cadence. Each closure releases its
own binding. The next run of a peer binds a slot once that peer's earlier connections in the slot
have closed.

Memory and CPU execution are isolated by class:

| Class | Memory budget | CPU execution class |
| --- | ---: | --- |
| Management | 8 MiB | Control |
| Commands and replication | 24 MiB | Control |
| Relay | 192 MiB | Data |
| Bulk | 32 MiB | Bulk |
| Bulk receive windows | 16 MiB | None |

The total interconnect memory budget is 272 MiB. Reservations cannot borrow from another class. The
bulk receive windows are a class of their own because an open bulk stream charges the chunks its
reader copies out of it to Bulk. A stream waiting for a window therefore never holds the room an
open stream's next chunk needs, and an open stream needs nothing more from the window class to
finish. A reader that only passes a chunk on, as one does that writes it to a file, takes it as it
lies in the window and charges nothing for it. A full
window class delays new bulk streams and never stalls one already running. Sixteen default windows
fit, as many as the resource and snapshot transfers a node admits outbound at once. The
Data holds two worst-case operations, each consisting of a 32 MiB encoded body, a 32 MiB
decoded batch, and 16 MiB of decode scratch space. The commands and replication budget holds the
four decoded replication batches a follower keeps resident beside one batch being encoded, so a
follower whose receive window is full can still produce the answer that releases it. Startup
validates the relationships among operation limits and these budgets, including the paired work
that must fit for independent operations to keep making progress.

No stage of a request waits for room while it holds a charge of the same class. A typed request's
caller gives the payload's charge back before the envelope's encoding copies the payload, and the
answer envelope's charge back before the typed answer's decoding copies its payload. A request
leases its stream before it encodes its payload and keeps the stream until its answer is decoded,
so a peer connection's stream slots bound its copies. An encoding whose output outgrows its charge gives back what it holds and waits for the
larger charge, holding nothing.

Every request and answer body declares its length (`content-length`), and its receiver waits for
the body and the room its decoding takes as one charge while it holds nothing of the class, then
reads and decodes within that charge, which the decoded value keeps. A body without a declared
length, or carrying more or fewer bytes than it declared, is malformed. A nested payload decodes the
same way at its own stage: once the envelope that carried it has given its charge back, its copy and
its decoded value are one charge, waited for while the decoder holds nothing. That charge travels
into the CPU job, so cancellation of the enclosing request cannot release it before the job releases
its bytes. A typed request's charge is given back before its handler runs, so a handler's own work
never waits for room behind the request it serves; the connection's stream places bound the request
meanwhile. A memory charge larger than its whole budget answers HTTP 413 while a byte or duplex
stream opens, and a budget or pool closed because the node stops answers 503; neither means that
the input was malformed. A full class answers nothing, because every opening waits for its room.

Stream slots are isolated per connection, and therefore per peer. Memory budgets are isolated per
class, and they and the data-path semaphore serve every peer of the node. A slow or stalled peer
therefore holds at most the stream slots of its own connections. Unanswered shared management
operations to that peer share one `shared` joint stream while liveness, consensus, cancellation,
and discovery continue on their own isolated lanes on the same connection. Every connection to
another peer keeps all of its slots. A stream whose reader stops reading holds one receive window
of response bytes, which on a bulk stream is its backed bulk receive window. Flow control stops the
producer once that window is spent, which is backpressure, not failure: the stream waits for its
reader for as long as the connection lives, and its reset, the connection's end, or the caller's
own deadline returns its admission and memory. A relay batch the
receiving application holds without admitting keeps the reservation of its exact body, the largest
decoded batch, and decode scratch. Another channel
still receives grants and admission beside it, and cancelling the held batch returns the whole
reservation once the application drops the batch. Once the application has decoded a batch, it keeps
only the batch's body and decoded columns charged while its runtime takes the batch in.

Every pool encodes and decodes its frames the same way, management, commands, replication, relay and
bulk alike. An encoding or decoding job whose charge is at most 64 KiB runs at once on the async
worker that serves the frame, and a larger one waits for a data-path permit, behind the jobs that
asked before it, and runs on a protected blocking thread ([Where CPU Work
Runs](./execution-primitives.md#where-cpu-work-runs)). The one exception is a [state
inspection](./state-inspection.md)'s page stream: an inspection answers a statement, so the owner's
encoding of its descriptor and Arrow bodies, and the reader's decoding of them, wait for the control
permit instead, and a page never waits behind the data work whose state it reads. Nothing else on
the interconnect takes the control semaphore, so no other frame waits behind a compile. A typed
request runs several jobs in turn, encoding its payload and envelope and later decoding the
response. Held data-path permits hold each large one back until one frees, the request's own jobs as
well as its answer's: the executor's semaphores are backpressure on the node's resources, never a
reason to refuse a frame. Heartbeats, votes, acknowledgements, hellos and other small frames run at
once, so they never wait for a permit. The caller's reset, the connection's end and a deadline the
caller named end every wait, and a request that fails at one of its later stages fails with
`RequestError::Transport`.

Every frame between nodes therefore waits for its place and its room, in both directions. What
differs between protocols is what ends a wait: an answer waits until the exchange it answers ends,
and its decoding for as long as the request lives. Each protocol's waits end as follows.

| Protocol | What its frames wait for | What ends the wait |
|---|---|---|
| Joint stream (typed requests, one-way control frames, relay admission status and cancellation) | One request frame and one answer frame of the lane's stream at a time: caller encoding, peer reading and decoding, peer encoding of the answer, and caller reading and decoding (plus the watermark charge of a relay cancellation that fences an ungranted position) | The caller leaving, which withdraws its operation at the peer (or resets the stream when the last caller leaves); the stream's end; the deadline the caller named |
| Connection handshake | The dialing node's hello and the accepting node's reading of it, then the accepting node's answer, accepted or refused, and the dialing node's reading of it | The dialing node's setup deadline, which closes the connection |
| Relay grant | The sender's grant request on the relay pool, the receiver's reading of it and the whole charge of the operation it grants, then the receiver's disposition and the sender's reading of it | The sender's reset; the connection's end; the wait the sender declared, its delivery's admission bound, after which the receiver answers a capacity refusal |
| Ack resolution | The sender's encoding of the ack and the registrar's reading and decoding of it | The sender's reset; the connection's end, after which the sender sends the ack again while the registrar stays live |
| Duplex stream | The opening and every frame either side submits, encoded and decoded | The stream's reset or end; the leader's answer deadline on a Raft append stream, and either side's heartbeat silence limit on a client consumer stream or producer link |
| Byte stream | The opening, encoded and decoded, every job of the answer once the handler has done its work, and the caller's reading of it | The caller's reset; the connection's end; the caller's own deadline |

The reasons, protocol by protocol:

- **Connection handshake.** The accepting node's answer carries a binding it has already validated
  and registered, and losing it would make the
  dialing node set its connection up again from the TLS handshake. A refusal is the accepting
  node's verdict on the dialing node's prerequisites, which the dialing node reports and counts as
  the reason its connection did not bind.
- **Relay admission status and cancellation.** The status is the receiver's verdict on the attempt,
  and a cancellation it answers is already applied. A cancellation that must fence a position waits
  for its watermark's charge, as transfer work, while the query holds nothing of the node's total,
  since the fence is
  what makes the cancellation hold. A terminal status whose answer never left stays answerable, so the query the sender
  repeats finds the same status.
- **Relay grant.** A grant the receiver has no room in Data for waits for that room. Its request is
  read and decoded under one charge, and once it is known the whole charge of the delivery it
  grants, the batch's body, its decoded columns, decode scratch, the acknowledgement watches of the
  rows it registers, the metadata the grant keeps and the watermark the delivery's outcome records,
  is waited for, as an arriving batch, while the grant holds nothing of the node's total. The sender
  declares how long the receiver may hold the grant (`x-nervix-grant-wait-nanos`): half the
  delivery's dispatch timeout, the same half it waits between asks, and at most half of what its
  exchange has left. A grant still without room, or without a data-path permit to decode it, when
  that wait ends is answered with the capacity refusal `RelayGrantRefusal::Memory`, which the
  delivery is held back on and asks again with, so the exchange never outlasts the stall bound its
  sender gives it. A total closed because the node stops is refused with it too. A delivery with
  more rows than the receiver has Data for does not wait and is asked for in parts, as
  [Held Deliveries](#held-deliveries) describes. A request that describes more rows than the
  receiver reads about at once waits for nothing: its declared length says so, and the refusal
  answers it before any of it is read. A grant the receiver issued already holds its room in Data,
  so losing its answer would leave the grant held until the
  sender reconciles the indeterminate attempt.
- **Requests on a joint stream.** A finished answer waits for its turn without a charge, and its
  frame is encoded only when it is written, so a stream holds the room of one frame however many
  answers it owes. If each answer held its own, those two nodes owe each other could fill the class
  on both, and neither would have the room to read what frees the other's.
- **Ack resolution.** An ack carries the outcome of a delivery its sender already resolved, which
  nothing presents again.
- **Duplex streams.** One codec encodes and decodes every frame, the opening included, and every
  frame waits, in both directions. A frame reader gives back what it holds before it waits to grow,
  and hands each frame over with its bytes out of its charge, so the frame's decoding never waits
  for room behind the reader. A receive its caller abandons during either wait leaves the wait to
  the next receive, with its bytes and its place in the class's queue, so no frame is lost while the
  stream lives. A client consumer
  stream's serving node sends heartbeats and a close besides its settlements, and a producer
  link's serving node sends clearances, which answer the owning node's admission, besides
  heartbeats, closes and detaches. A refused heartbeat or clearance would end the stream and every
  consumer or producer on it, and a refused Raft batch would end the append stream and make the
  leader send again entries the follower may already hold. A side that hears nothing within the
  heartbeat silence limit ends its stream, so a class that stays full longer than that ends a
  consumer stream or producer link as a lost peer would. The answers carry a durable append, a
  delivery, an admission or a settlement. A Raft follower decodes one batch at a time into its
  resident window and encodes its answers one at a time, after the batch each one answers has
  given back its charge, so an append stream holds at most one waiting frame in each direction on
  each node. A heartbeat or vote therefore waits
  behind at most two short jobs per stream, far inside an election timeout of six heartbeat
  intervals or more.
- **Byte streams.** State inspection pages are the owner's answer to a read it has already served:
  the encoding of their rows, the identity of each body and the reply wait, and so do the reply's
  decoding, the body's identity check and the rows' decoding at the coordinator, which receives the
  page together with the room its descriptor's decoding and its body's decoders take. Checkpoint, offset, captured-section, snapshot and resource-archive transfers
  already wait for a place on every job of their answers.

A one-way control frame waits like every frame: a replica's state replication ack
(`StateReplicationAck`), a checkpoint announcement (`StateCheckpointAvailable`), a runtime error
event (`RuntimeErrorEvent`) and a termination notice (`Terminate`). Each carries a fact its sender
already established and nobody sends again, so a full class holds the frame back rather than losing
it. The receiving node reads and decodes the frame under one charge, its body and the room its
decoding takes, while it holds nothing else of the class, and the charge stays with the frame until
the application takes it. A frame that finds the application's incoming queue full waits for a
place in it, and its stream holds the sender back meanwhile; the application drains that queue
without waiting on the transport. Only a queue the application has closed refuses the frame. The
sender's reset ends the wait for room and the wait for a place alike and gives the charge back, so
a frame waits no longer than the exchange that carries it.

The [stalled-peer simulation](./interconnect-simulation.md#stalled-peer-isolation) checks these
bounds with exact values: a stalled peer and a healthy peer share one hub, and every observation of
the hub's pools, streams, admissions, CPU permits, and memory budgets stays within its configured
bound until teardown releases them.

## Exchange Forms

The interconnect provides five exchange forms. Each keeps transport mechanics separate from the
operation's domain semantics.

1. **Bounded event.** One-way control envelopes travel over their traffic class's shared [joint
   stream](#joint-streams) and complete once the receiver accepts the event into its application
   queue. Asynchronous relay acknowledgements travel over their own ordered stream
   ([The Acknowledgement Stream](#the-acknowledgement-stream)).
2. **Typed request and response.** The request type declares its operation name, response type,
   traffic class, isolation lane (subquota), and live-target requirement. Every typed request
   travels over its lane's [joint stream](#joint-streams) to the target peer. Remote typed errors
   are kept distinct from transport failures. Application health, consensus RPCs, discovery, and
   domain-clock progress each use their own lane so their isolation and typed outcomes apply
   independently of shared traffic.
3. **Streamed response.** The receiver declares the exact byte length, then sends a flow-controlled
   sequence of chunks. The reader rejects early end and extra bytes. Dropping the
   reader cancels the stream and releases its reservations. The producer's opening callback and
   each chunk carry a local `StreamHandlerError` report; an admission, storage, or encoding cause
   stays beneath that handler context until the response reaches the wire boundary. A chunk the
   producer wrote may be larger than the reader's window, and it is written as the reader's
   flow-control grants admit it. A reader that grants nothing is applying backpressure and a
   producer whose next chunk is slow is busy: the stream waits for either for as long as the
   connection under it lives, as [Liveness And Deadlines](#liveness-and-deadlines) states.
4. **Ordered duplex stream.** Each direction sends length-prefixed, validated frames in order and
   may close independently. A frame whose bytes fit one 16 KiB HTTP/2 DATA frame beside its
   four-byte length prefix crosses in exactly one, the prefix first, when the writer holds the
   frame's only handle: the writer moves the bytes behind the prefix under the frame's own charge,
   so a small frame costs both nodes one DATA frame rather than two. A larger frame, or one whose
   bytes another holder shares, sends its prefix in a DATA frame of its own and its bytes, uncopied,
   in DATA frames of at most 16 KiB. The reader reassembles frames from whatever DATA frames carry
   them. A link bound to dialing, a client producer link or consumer stream,
   opens within the connection-setup budget; any other stream opens under the liveness of its peer
   alone. An idle established stream is valid; the owning protocol sets the timers it defines for
   answers it is awaiting, as Raft does for its append stream. The initiator's sender reports when the peer's flow control last accepted its
   bytes, so that protocol can tell a slow answer from a peer that accepts nothing. Receiving is
   cancel-safe on both ends. A frame is written as the receiver's flow-control grants admit it, and
   a receiver that grants nothing holds the frame back for as long as the connection lives. A receive
   can wait twice after it took bytes off the stream, each time under the pool's memory admission.
   It waits for room for the chunk they came in, whose bytes go back to the stream's flow control
   only once they are charged. And it waits for the decoding of the frame they complete, which runs
   inline or behind the data-path semaphore. A receive its caller abandons, because a timer or
   command it selects against won, leaves either wait to the next receive, with its bytes and its
   place in the queue of its memory class, and the next receive finishes it before it reads on.
   However full the class is, an abandoned receive loses no frame and no part of one, and reorders none.
   What a kept wait is granted stays granted to it, so a caller goes back to its receive, or drops
   its receiving half, before it waits for room in the same class itself. A stream has one codec, fixed by
   its operation's pool class: the opening message, the initiator's frames and the responder's
   answers are all encoded and decoded through it, under that class's memory admission and
   within its payload limit, so what one end encodes is exactly what the other decodes. A frame
   that would grow past the limit fails to encode, as a typed failure of the end sending it, before
   any of its bytes is sent. Consensus append traffic,
   [client producer links](#client-producer-links) and
   [client consumer streams](#client-consumer-streams) use this form.
5. **Relay delivery.** A grant request on the relay pool reserves receiver capacity before an Arrow
   body is sent on the same pool, followed by explicit runtime admission and optional downstream
   record acknowledgements.

A typed request separates the operation's own outcome from the transport's. A handler that cannot
produce its value answers with one of four classes, and the asking node acts on the class rather
than on any text. **Rejected** means the answering node does not serve that subject at all, so a
caller working from a stale schedule resolves the owner again instead of retrying the same node.
**Unavailable** means the subject does not exist there. **Not ready** means it exists but cannot
answer yet, so the identical request can succeed later. **Failed** means the operation ran on the
answering node and lost.

Every class names the subject it refused: a domain, one entity of a domain, one kind of runtime
state held for an entity, or one subscriber's interest in a relay. The caller therefore reports what
failed without retaining the request it sent, and it never has to parse a message to decide what to
do. Only the failed class carries the answering node's own description, because a failure inside
another node's subsystem is opaque to the caller and that text exists for the operator reading it.
State snapshot exchange, dataflow node status, the answers of the drain exchange, entity gating,
metric description, relay, hash map and ingestor description, hash map queries, and
subscription-interest visibility all answer in these terms. A dataflow node status request names one execution unit of its
node, so an emitter with several [instances](emitters.md#emitter-instances) is asked about each
instance at that instance's owner; a node scheduled as one unit is asked about its `Single` unit. A
paused domain's or entity's drain progress reports each publishing emitter with the unit that
publishes, so instances of one emitter are reported apart. An emitter's dataflow node status carries its retried
failure with whether that failure is a misconfiguration, the destination's back-off hint it
honours, and the milliseconds that remained before the owner gives up its oldest retried unit when
the owner answered, so `DESCRIBE EMITTER` on any node shows the owner's `misconfigured:`,
`server back-off:` and `give up in:` lines. An ingestor description is the execution owner's report
of the ingestor, the back-off hint a paced ingestor honours included. Its last decode rejection
crosses as a typed record: a
reference, an instant, what refused the payload (a codec name, or the connector kind for a message a
paced poll could not decode), field paths, an optional Kafka or syslog position and the rendered
diagnostic. The asking node renders that record; it never parses one.

Each handler registration publishes a complete replacement dispatch table, so an arriving operation
finds its handler without taking a lock and registrations that race each other all take effect.
Registrations racing for one operation name within an exchange form publish it exactly once, and
every other one is rejected as already registered. Discovery likewise publishes the complete
live-node set at once, and the live-target check a typed request makes reads that set without a
lock. A request waiting for its target to leave registers for membership changes before it reads
that set, so a change published between the read and the wait still ends the wait. Until discovery
publishes its first set, every target counts as live so that bootstrap discovery can reach its
peers.

### Joint Streams

Every typed request, one-way control envelope, and relay status or cancellation request to a peer
travels on the long-lived joint stream of its `(peer, pool class, subquota)` lane. Each lane leases
one active stream slot (with one replacement slot reserved while a previous stream closes), so no
hand-picked stream count caps concurrency on any lane, while unrelated lanes remain physically
isolated on separate HTTP/2 streams. A caller sends a request like any other and receives the same
typed answers, process-epoch fences, and transport failures.

The first caller opens the lane's stream and leaves with it. Later callers on that lane follow
without waiting for earlier answers. Every frame carries a sequence number, by which its answer
names it, so answers come back in the order they are ready. The node that answers hands each
operation to its handler as it arrives: typed requests dispatch to their registered handler,
one-way control envelopes deliver into the peer's incoming queue, and relay status/cancellation
frames run against the peer's relay owner and retire terminal records after the answer is written.
No unanswered operation holds a later one back, and only HTTP/2 flow control and class memory
budgets bound what is in flight.

A caller that stops waiting withdraws its request. The peer is told and ends the work for it, and
every other request of the stream goes on. When the last caller withdraws, dropping the stream
resets it so the peer stops any remaining work at once. Once nobody waits for an answer, the stream
ends cleanly; the next operation opens a new one, so a node keeps no idle stream. While the
stream's connection is being replaced, later operations go to a new stream on the next connection,
and the earlier one still brings the answers it owes.

A stream that breaks fails each of its waiting callers with a report of its own, which names what
broke the stream. Every caller then decides by itself whether to ask again, as [Sending A Request
Again](#sending-a-request-again) describes. A request or an answer that cannot be encoded, or a
process-epoch fence mismatch, fails only its own caller. An answer to a request the stream never
carried, or two unanswered requests with one number, are protocol errors and break the stream.

### Drain Exchange

A coordinator that waits for nodes to reach a state asks each node once, and asks them all at
once, over the drain exchange: an ordered duplex stream it keeps to each peer while it has a
question outstanding there. The exchange carries twelve kinds of question, each with its own
coordination identity. A question either settles, and the node answers it once it reaches the
asked state, or stands, and the node acts on it and announces each new reading until the coordinator
withdraws it:

- **Entity.** One step of the drain of an entity gate's hold, which the question names beside its own
  identity: by the hold's coordination identity, which the node accepts only when it authenticates
  to the asking peer, or by a planned move's step, which the node accepts only from that step's
  leader. The relay step settles once the relays the hold closed handed on every batch they
  accepted, whatever their readers hold. The hand-on step settles once the node's share of the hold
  handed on everything it held, whatever its ingestors still wait for and whatever another participant
  hands on to it later. The settle step settles once the share holds nothing and no acknowledgement of
  its ingestors is outstanding, and then freezes what a planned move moves. A planned move asks for
  the steps each scope its hold grows by needs, the next one once every participant answered, as
  [Planned Ownership Handoffs](./control-plane.md#planned-ownership-handoffs-and-failover) explains.
  The gate of a model change asks the settle step alone. A phase of its hold asks the hand-on step
  before it when rows can pass between the cluster nodes the hold covers, because the next phase
  relies on what every one of them handed on.
- **Paused domain.** Stands. The node announces its part of a paused domain: whether an ingestor
  admits or has rows it took in left to hand on, a generator produces, an acknowledgement root is
  unresolved or an emitter holds a message. The coordinator finishes once every node's newest
  reading shows none of them. The question names the runtime revision whose application paused the
  domain on the coordinator, and the node announces nothing until it applied that revision itself,
  so no reading comes from a state older than the pause. The question also names one of two steps.
  In the release step the domain's units run on. In the rest step windows and WASM processors start
  no result of their own any more, and the reading adds what those processors have in hand on the
  node, whether a record waits there for what only another record brings, and how many rows the
  domain's graph there ever started itself. [A Paused Domain At
  Rest](./data-plane-concurrency.md#a-paused-domain-at-rest) explains how the coordinator compares
  the readings of two rounds. The question names the processors whose state the change that paused
  the domain ends, too. In both steps their units go on to send what falls due in them, and every
  branch of a reorderer among them releases the rows it holds, in the order of the key that admitted
  them, and every row that reaches it during the pause at once, so the rows leave while the rest of
  the domain still carries them on. A node whose domain runs on without the change, as after a drain
  that ran out, lets all of its units run on and holds its rows again.
- **Backup cut.** One step of a backup cut's drain: the quiet step stands, the confirming
  force-flush generation and the last look settle.
  [Backup And Restore Architecture](./backup-and-restore-architecture.md#the-quiesced-cut) owns the
  steps.
- **Drop report.** Settles once the node applied everything that the runtime revision that dropped
  entities changes in their domain, with what it discarded, as the DROP report described under
  [Remote Relay Delivery](#remote-relay-delivery) collects it. A node that keeps a dropped ingestor
  for a hostname that passes to another domain settles after the hostname passed.
- **Stop drain.** One step of a domain's stop drain, carrying the stop's `began_at_revision`: the
  release step stands, the confirming step puts timed processor units to rest (unless the domain
  already ran on at or after `began_at_revision`), reads the view and starts the confirming
  force-flush generation before settling at once, and the settling step settles once that generation
  completed on the node, or as soon as the node holds work in motion again. The settling step reads
  the domain only after the application [applied what had
  arrived](#waiting-until-received-envelopes-are-applied). [A Domain's
  Stop](./shutdown.md#a-domains-stop) owns the steps.
- **Stop report.** Settles once the node's teardown of the stopped domain ended, with what it cut,
  or at once when the node holds no report for that stop.
- **Partition transition.** Settles once every unit the question names, which the leader's
  committed schedule runs on the node, publishes holdings in the parametrizer's epoch that hold,
  claim and park no key outside their partition, with those holdings. The leader asks each node
  that runs a unit of the parametrizer's keyed entities once per transition and retires the
  transition when every node answered, as [Changing The Partition
  Count](./relay.md#changing-the-partition-count) describes.
- **Record delivery.** Stands, and has no reading. The node keeps delivering the rows the graph
  nodes the question names hold on it, and those that reach them later, for an entity gate's hold
  that waits until an ingestor's records are finished. The coordinator reads what is left from the
  ingestor's own node, as [Planned Ownership Handoffs And
  Failover](./control-plane.md#planned-ownership-handoffs-and-failover) describes.
- **State change run.** Settles once a run the coordinator started on the node ended, with what the
  run changed, or at once when the node has no such run. Any node asks it, because any node serves a
  statement that changes state. [State Change Runs](#state-change-runs) owns the run.
- **Publication rehearsal.** One step of going through a partition topology publication that failed,
  while every ingestor keeps running. Every step settles, and the node carries none out before it
  applied the runtime revision the question names. The records step settles once every planned move
  that held one of the graph nodes it names on the node let go of it, every record their ingestors on
  the node had read is finished wherever its rows went, and the batches, the buffered rows and the
  failed publishes those graph nodes held on the node have left. What reaches them later holds it
  up nowhere. The copy step stands in for one capture of the publication's handoff. It settles once
  the node read what it saved for one unit and had the named share of every checkpoint, the whole or
  an empty one, on stable storage before it read the next. Three steps go through the takeover of
  one unit. The reading step settles once the node read one share of what it saved for each unit
  named, as the named recipient gets them: the units side by side for the node itself, and otherwise
  as many checkpoints at a time as one node can fetch from another. The merging step settles once
  the node wrote as many checkpoints as the unit it would take over has, each on stable storage
  before the next, and the recording step once it wrote its record of that unit. A handoff's
  captures each wait for a stream slot, which a rehearsal's questions do not, so the leader has no
  more copy steps under way on another node than the handoff could have captures. The answer carries
  no reading: the leader measures how long the steps took, because no node can tell from its own
  part whether all of them fit one deadline. A rehearsal has no operation ceiling. The leader
  withdraws its questions once an input of the publication changed or its leadership ended. [A
  Publication That Fails](./partitioned-branches.md#a-publication-that-fails) describes when it
  rehearses.
- **Unit sync.** Stands, and settles only when the node could not save the unit. The leader that
  runs a [`SYNC`](./domains-and-time.md#saving-a-domain-on-request) asks the node that runs an
  execution unit to save what the unit holds at once and to bring it to the level of the statement:
  whether what was saved has to be on disk, and how many replicas have to hold a copy. The question
  names how the node owns the unit: as its only owner, under a history, or as one of the servers
  that all run the unit and each keep a part of their own, which no history numbers. A node that
  does not run the unit that way yet, or no longer does, waits, and so does a node on which a
  planned move holds the unit frozen. The node announces what the unit waits for, with how many
  replicas confirmed so far, or that the unit reached the level. The leader brings the units it runs
  itself to the level without an exchange.
- **Unit copy.** Stands, and nothing settles it. The coordinator is the unit's owner here: it asks
  each replica the committed schedule assigns whether its copy has reached what the owner saved, and
  asks none when the level asks for no copy. The question carries the revision the owner saved of
  each state the unit keeps once, its branch list included, and one cursor into the owner's catalog
  of branch checkpoints for the states of all its branches, so its size does not grow with their
  number. The replica fetches what it lacks at once and announces whether its copy is behind or
  held. It holds the copy once its own store does and, when the level asks for the disk, once it
  synchronized that store. A replica that can store no copy any more refuses the question.

The node holds each question registered with the owners of what it reads before it reads them, so
the state changing between its read and its wait still wakes it, and it streams each new reading as
progress. While it holds a paused domain's question, a cut's quiet step or a stop's release step, it
drives the force flushes that release the work it holds, including work another node's flush sends
it after its own part drained; a standing question is how the coordinator keeps every node doing so
until the last one drains. A record delivery question drives flushes of the graph nodes it names
alone, and a rehearsal's records step asks each of their units for one. The node takes a paused
domain's, a backup cut's, a drop report's, a stop's, a partition transition's, a record delivery's or
a publication rehearsal's question only from a coordinator it sees leading, and holds the question
until it does. A unit's sync and copy need no such check, because they decide nothing and what they
ask for is bound to how the node holds the unit. Answering never installs runtime state: a replica
asked for its copy has the tasks that keep the copy current fetch it.

The exchange uses one of the management connection's eight progress slots per peer for all of a
coordinator's questions to that peer, leaving the liveness subquota to probes. A node that leads and
also owns units asks a peer in both roles over the same exchange, so it holds at most one exchange
to each peer however many units a `SYNC` waits for. Cancelling or withdrawing a question removes it
while the others continue. Each endpoint retains one record and at most one unsent progress update
per question, and a newer update replaces an older unsent one. Connection loss moves outstanding
questions to the replacement connection with the same identities, so a node that restarted is asked
the same question in its new run; a run still starting refuses the exchange until it registered its
handler, and the coordinator opens it again as [a refused request is sent
again](#sending-a-request-again). The coordinator's operation ceiling, where its operation has one,
ends every question it asked. A `SYNC` has none: the leader withdraws a question once the schedule
gave the unit to another node, and all of them when the statement ends, and an owner withdraws what
it asked its replicas together with the question it answers. A question that ended without an answer
is asked again, under a new identity, once its node can answer: once it is live again when it left,
and once the run the question reached ended and the node is live after any other failure. Nothing is
asked again on a timer. No reading of a `SYNC`'s question outlives the question: until the next one
is answered, the leader waits for the unit again and an owner no longer counts the replica.

The registered `unit-sync-wire` property sends both questions of a `SYNC`, with every reading and
answer, through the exchange's production codec and requires each to arrive complete. It covers the
only unit of an entity, a partition and an instance, owned by one node under a history or run by
every server, copies on disk and in memory for any count of replicas, and revisions of all ten
replicated states including correlator records, with and without a cursor into the branch catalog.
It covers every wait and refusal along with zero, generated and full-width counts of confirmed
replicas. `unit-sync-wire-malformed` damages the same messages and requires a typed decode refusal
or a complete stable re-encoding, with every memory reservation released. See [Property Testing
And Fuzzing](./property-testing-and-fuzzing.md) for their domains.

## Liveness And Deadlines

Whether a peer or its connection is gone is decided once, beneath every exchange. Each connection
pings its peer at HTTP/2 every half of the committed `NODE_UNAVAILABILITY_TIMEOUT` and closes when a
ping goes unanswered for a quarter of it, and each node probes every peer's application health on
the same committed policy, as [Application Health And
Availability](#application-health-and-availability) describes. A connection that closes fails every
stream it carried. Membership decides that a peer left: a typed request that requires a live target
ends as `TargetLeft` when its target leaves the published live set, and so does the opening of a
stream, whether it still waits for a connection, a stream slot or the peer's answer. A stream that
opened ends with its connection. A departed or replaced owner is replaced by failover, whose route
change ends the deliveries and streams that named it, including a delivery still asking that owner
what became of its batch once this node's own probes cannot reach the owner ([Cancellation And
Branch Changes](#cancellation-and-branch-changes)). A stopping node goes on judging its peers until
its runtime has stopped, so whatever its runtime's stop still waits for ends as it would while the
node serves ([Terminal Teardown](./shutdown.md#terminal-teardown)). Connection setup, the one
exchange that runs before a connection exists to watch, keeps its five-second budget covering DNS,
TCP, TLS, HTTP/2 and connection binding; refusing a connection during binding is part of setting it
up and uses the same budget.

Nothing above that decides it again. An exchange with a peer whose connection lives, a typed
request, a streamed response, a duplex frame, a relay grant, body, status or cancellation, an
acknowledgement or a progress report, waits for its stream slot, its receive window, its encoding,
the peer's answer and every chunk for as long as that liveness holds. A peer that is slow, busy or
applying backpressure, by granting no flow-control credit, answering from a full queue or waiting
for memory, costs the exchange latency and never fails it. A peer that never answers on a live
connection is a defect to surface, not a timeout to turn into a failure and a retry. The transport
therefore has no per-stream progress timeout and no per-request deadline class.

An exchange ends at a deadline only when its caller names one, as an `ExchangeDeadline` that says
which of three kinds it is:

- **Operation ceiling.** The ceiling the operator set for the whole operation the exchange belongs
  to, such as an entity gate's `ENTITY_GATE_DEADLINE`, a drain's `DOMAIN_DRAIN_TIMEOUT`, the
  shutdown timeout, a relay delivery's `REMOTE_RELAY_TOTAL_TIMEOUT` or a backup's `TIMEOUT`. The
  operation fails and keeps the work it held.
- **Caller.** The deadline of a caller that still holds its input and waits for the answer, such
  as a client's state read. The caller answers its own caller with a typed retryable refusal.
- **Protocol.** A timer the protocol itself defines: a Raft RPC's, from OpenRaft's options and the
  node's Raft settings, and a liveness probe's.

Such a deadline bounds the whole exchange, waiting for a slot or a window included, and an exchange
that passes it fails as `DeadlinePassed`, naming the kind. A [state table
read](#state-table-page-operation) names its deadline for less, through
`Transport::request_stream_waiting_until`: only what the request waits for while nothing answers it
ends there. That is a free stream with its receive window and memory to write the request in, and
[at its owner](#wire-contract-and-payloads) memory to read it in and whatever the page waits for.
Giving up then loses nothing, because nothing has been looked at. An owner that has something to
answer with is waited for as long as it lives. A planned change of a connection, a certificate
rotation or expiry, or a peer's departure, drains the streams the connection carries until they end
and cuts none of them. Only a node's terminal teardown bounds that drain, by its task grace period:
the transport closes whatever remains once it passes.

### The Link To Each Member

The transport publishes, for each member a request waits on, whether this node holds a connection
to it that can carry a new request of each pool class, and how many connections of each class it
has established to it. The link changes when a pool slot registers or loses a connection, when a
slot is retired, and when the member's target is installed, replaced or withdrawn. It holds one
value per member and no queue, and a member that no one waits on and that has no target is
forgotten. A waiter names the member and the pool class of the request it will send:
`Transport::link` subscribes, and `LinkState::usable` resolves once a connection of that class
exists, at once when one exists now. A subscription starts from the link as it is, so a change
between a waiter's read and its wait wakes it, and a burst of changes costs it one wake. A class the
transport dials only for a request, such as bulk, starts dialing when a waiter asks for it. The
waiter asks at each link it reads that cannot carry its class, so a target that replaces the
member's while it waits, as after a restart at another address, is asked too.

The link reports the connection lifecycle that the pings, the health probes and membership above
already govern. It is not liveness: it changes no health verdict, availability view or membership
decision, and it arms no timer. A connection whose peer sent a GOAWAY counts as able to take a
request until the first one it refuses. That request is sent again as soon as another connection to
the peer can take it.

The runs the connections bound follow the same rule. `Transport::peer_run` reads the run of a
member its latest authenticated connection bound, and `Transport::target_is_live` whether the live
membership the node gave the transport lists the member. `Transport::subscribe_peer_runs` wakes at
each republication of those runs: a connection binding a run, a newer one included, and each live
membership the transport is given. A waiter marks it seen with `PeerRunChanges::mark_seen` before it
reads them, so a change after the read wakes it. [Domain clock delivery](#domain-clock-progress)
ends an attachment on these runs and Raft membership, and resumes a delivery when the live
membership lists its receiver again, never on gossip.

### Sending A Request Again

A typed request that fails on the way, because the connection under it broke or its peer could not
take it yet, is sent again by `Transport::retry` until the member answers it. Each send reads the
member's link first, and after a failure that a later send can avoid the request goes again:

- at once, when a connection that can carry it was established after the failed send began, and
  the pauses start again from the first;
- once such a connection exists, while none does, with no timer armed;
- otherwise after the next pause of the retry back-off, while the connection that carried the
  failure stays.

The retry back-off is the one pause every retry towards another node waits out: a pool slot's
redial, a request sent again and the relay cancellation re-ask. Its first pause is
`--interconnect-reconnect-backoff`, 200 milliseconds by default, each pause doubles the next up to
`--interconnect-max-reconnect-backoff`, five seconds by default, and
`--interconnect-reconnect-jitter-permille` shortens each pause by up to that many thousandths, none
by default ([Node Settings](node-settings.md#transport-resolver-and-database-capacities)).

An answer ends the retries whatever it says: a refusal the answer carries is its caller's to read.
The member leaving, for a request that requires a live target, the end of the run a request is
addressed to, this node's transport stopping, the caller's stop or deadline, and a failure no later
send avoids end them unanswered, and the caller receives the last failure with the `RetryEnd` that
says which. A joining node's clock probe, a subscription's interest check, a domain clock's
progress delivery, a planned move's gate engagement, gate release, handoff confirmation and
preparation discards, and a forced recovery's checkpoint description question (`StateSyncRequest`,
bounded by `OWNERSHIP_FORCED_RECOVERY_BUDGET`) are sent again this way, and
`Transport::retry_duplex` opens a duplex stream again the same way, as the
[drain exchange](#drain-exchange) does. A stream opening carries no typed failure, so a peer
answers exactly the refusals a later send may avoid with 503 Service Unavailable, and its opener
reads that status, never the refusal's text. A connection whose stream places are all taken resets
the opening with `REFUSED_STREAM` before it reads any of it, so that opening goes again as well.
When a stream ends while its opener or a sender of frames still writes, the failure names what
ended it, the peer's answer, its reset or the lost connection, because that decides what follows.

A one-way stream, such as a replica's copy of a checkpoint, a forced recovery's fetch of a
surviving replica's checkpoint (`FetchStateCheckpoint`, bounded by
`OWNERSHIP_FORCED_RECOVERY_BUDGET`), a listing of branches or the state of a key that moved, only
reads at its peer. `Transport::retry_stream` therefore requests it again when its connection is
lost, while the stream opens or after a part of it arrived, as soon as a connection can carry it.
A request whose answer names or carries such a stream is one attempt with it, so both are sent
again. What had arrived is dropped, and the stream starts again from its beginning. A stream that
its peer resets, or that breaks the length or the chunk bound it declared, ends the retries, as a
copy whose digest does not match does.

The opening of a duplex stream may already have had its effect at the peer when the connection is
lost, so the loss ends its retries and its caller decides what follows. The [drain
exchange](#drain-exchange) moves its outstanding questions to the replacement connection with the
same identities.

An envelope another node needs and that has no answer, a relay admission outcome or a replica's
acknowledgement of a checkpoint, is sent again the same way by `Transport::retry_envelope` until the
member takes it. Such an envelope is sent for every delivery, so it follows the member's link only
once a send of it has failed, and a send that succeeds reads no link. A record acknowledgement and a
progress report are handed to [the acknowledgement stream](#the-acknowledgement-stream), which
carries what the member has not confirmed again itself; one that could not be handed over goes by
`Transport::retry_envelope`. The member leaving, the caller's stop and this node's transport
stopping end a send under way as well as a wait between two sends, because a send waits for its
connection for as long as that connection lives. An envelope its peer refuses with an HTTP status
over a connection that stays goes again after the retry back-off, since nothing announces when the
peer will take it. A replica's acknowledgement that ended because its owner left sets out again once
the owner is back, as [Membership, Consensus, And Bulk
Transfer](#membership-consensus-and-bulk-transfer) describes.

| Failure on the way | Sent again | What clears it |
| --- | --- | --- |
| The connection under the request failed, closed or was reset (`RequestError::Transport` over a transient transport error) | Yes | A connection to the member that can carry the request, which the link announces; while the connection that failed stays, the retry back-off |
| The connection under a one-way stream was lost while the stream opened or after a part of it arrived (`RequestError::StreamConnectionLost`) | Yes, from its beginning | A connection to the member that can carry the stream, which the link announces; while one stays, the retry back-off |
| The connection under a duplex stream was lost (`RequestError::Stream`) | No | Nothing: the opening may have had its effect, so the stream's caller decides |
| The peer sent a GOAWAY, so its connection refuses new requests | Yes | The next connection, which the slot dials at the first refused request and the link announces |
| A full pool on this node (`ConnectionCapacityExhausted`) or a full queue the peer reports | Yes | Room in the pool or the queue, which nothing announces to the sender: the retry back-off |
| A stream opening that a connection without a free stream place refused (`REFUSED_STREAM`) | Yes | A free place on the connection, which nothing announces to the sender: the retry back-off |
| A peer that has not registered the request's handler yet, or that is stopping (`HandlerNotRegistered`, `MemoryBudgetClosed`, `ExecutionPoolClosed`, or a stream opening it refused with 503) | Yes | The handler's registration, which nothing announces: the retry back-off; a stopping peer's connection then closes, which the link announces |
| No connection to the member | Not a failure | The request waits for a stream inside the transport until a connection exists or the member leaves |
| The member left (`TargetLeft`) | No | Membership ends the retries of a request that requires a live target; a caller that still needs the answer then waits for the member's return, `Transport::target_returned`, and starts them again |
| A newer run of the member, or a stale route (`PeerProcessChanged`) | No | The run's end, `Transport::peer_run_ended`, ends the retries of a request addressed to that run |
| This node's transport stopped (`ShuttingDown`) | No | Nothing: the retries end |
| The deadline the caller named passed (`DeadlinePassed`) | No | Nothing: the caller's deadline ends them |
| A stream its peer reset, or one that breaks the length or the chunk bound it declared | No | Nothing: its caller surfaces the failure |
| A request or answer that cannot be encoded or decoded, a wrong answer, a payload above its class limit, a wrong pool class or a coordination identity of another sender | No | Nothing: every later send meets the same failure, a defect to surface |

Whether a request that finds a pool or a peer's queue full waits for room or is refused is decided
apart from this retry; a refusal is sent again after the back-off.

One retry towards another node keeps its own pause: OpenRaft's pause before it replicates again to
a follower it could not reach, set by `--raft-replication-backoff` and
`--raft-replication-backoff-maximum`. OpenRaft sleeps that pause itself and only the end of the
replication stream cuts it short, so the return of the follower's link cannot end it, as
[Replication Pacing](./consensus-storage-and-replication.md#replication-pacing) describes.

## Remote Relay Delivery

The relay protocol connects the owner-local fan-out described in [Relay](./relay.md) to a concrete
runtime branch on another node. It preserves the Arrow batch as a columnar payload and carries only
bounded metadata beside it.

A logical outgoing channel is identified by the authenticated destination node, payload role,
domain, destination relay, and branch. Different channels may run concurrently. Within one
channel, the sender preserves FIFO order and permits at most one batch to wait for runtime admission.
Each sender channel has a unique incarnation and a monotonically increasing sequence number.

To see where a delivery waits, enable the `nervix_relay_admission=debug` logging directive on its
sending and receiving nodes. Use the channel incarnation and sequence number to match each
grant request and body transfer to the receiver's events. The receiver records a grant's wait for
membership to list its sender and its wait for memory, the body read, application handling, domain
and relay lookup, memory wait for acknowledgement tracking, batch decoding and admission reply.
Runtime events name a branch by its fingerprint.

Every relay payload names the unit of the relay its batch belongs to: the single unit of a relay
with one owner, or the partition of a partitioned relay that owns the batch's key, as [Relay
Partitions](relay.md#relay-partitions) describes. A producer resolves the partition once, when it
binds the channel for a branch, and the owner routes of that relay are a table of one owner per unit
that a schedule replaces whole. The table keeps the committed runtime revision that installed it,
and every payload sent to a unit's owner along it names that revision or a later one that kept the
owner; see [Cancellation And Branch Changes](#cancellation-and-branch-changes). A schedule that
moves one partition's owner retires only the channels of that partition's branches; the producers of
every other partition keep delivering on the channels they hold, and a forced recovery of one
partition ends the routes of that partition alone. A node admits a payload sent to a unit's owner
only for a unit it owns. One that reaches a node whose graph gives the unit to another node goes
back to its sender as owned elsewhere. Once the receiver has decoded the key it refuses, as
`RemoteRelayDecodeError::Unit`, a payload whose key lands in a partition other than the one the
payload names. A subscription or consumer payload carries the unit of the partition owner that
fanned it out.

An Arrow batch that goes to several nodes is encoded once for the deliveries that overlap: an ask
that begins while another one still has the encoded batch shares those immutable bytes. They go with
the last ask that carries them, so a batch that waits for its turn, or that its receiver holds back,
keeps none. A send repeated because its answer was lost carries the same bytes, and an ask made anew
after a refusal encodes the batch again. Delivery metadata, admission state, and attached record
acknowledgements remain specific to each destination channel.

Each admitted relay batch occupies a range of message positions under its originating relay
instance's ID. Runtime fan-out sends the ID and first position to each destination. When a delivery
splits because the batch is too much for one ask, each piece keeps its position in that range. The
receiver uses the number of rows to recover the piece's span. The DROP report collects these spans
and counts their union, so different copies and different splits of a message contribute once.

A destination receives one consumer delivery for a relay batch even when it runs both consumers of
that batch's partition and consumers shared by all partitions. The delivery names every reader it is
for, by the reader's graph node and by whether its work is awaited. The destination hands the batch
to exactly those readers, so its acknowledgement shares match them, and it answers an awaited reader
that it does not run as not processed. A processor unit receives only its partition's batches. A
handoff fences the selected unit's delivery while sibling units keep their channels and consumers.

The node's committed `PeerReceiveBounds` cap its encoded and decoded relay body independently.
The sender reads the claim through its already leased peer pool, without another routing-map
lookup. Publication retains connection slots and stream-release waiters. An absent claim does not
prevent bootstrap transport; the receiver still enforces its actual local limits.

Before creating an attempt, a receiver answers a new grant with `Resize` and its typed bounds when
the batch exceeds them. Existing attempts
and terminal positions are resolved first. The sender then halves the rows until a part fits. It
measures a part by what the part's own rows hold, so a part of a batch with `VEC` columns counts
its own lists and none of the batch's others.

A batch can also have too many rows for one delivery while its body is small. The grant request
describes every row: its two ingestion watermarks and its acknowledgement registration, at least 48
bytes a row whether or not the row carries an acknowledgement, and more when the registering node's
name is longer than eight characters. Sender and receiver each limit one request to their own
`--execution-relay-encoded-bytes`. A sender whose request outgrows that limit stops before it asks
the receiver for anything. A receiver whose limit the request's declared length exceeds answers
`RowDescriptions` before it reads any of the request, and its sender hears that answer while it is
still sending. A receiver whose relay memory has no room for so many rows gives the same answer once
it has read the request, as [Held Deliveries](#held-deliveries) describes.
None of them names a number of rows, so the sender halves the part and asks for that. The
delivery then goes on in parts exactly as it does under receive bounds, and both limits can shape one
delivery. A single row whose request alone outgrows a limit, as a row under a very long branch key
does on a node with a very small one, fails with `RowAboveDescriptionLimit`, which names the node.

The sending node's own memory can be too small for all rows of a batch as well. That node keeps a
record of every row whose acknowledgement it waits for, about 100 bytes a row, until the receiver
has reported the row's outcome. When the records of a batch, together with its body and its
question, take more than transfer work may hold, the node sends some of its rows at a time.
A batch the room could hold goes in smaller deliveries too, while other work leaves too little room
for all of it, and so does one whose body is longer than the sender encodes for one message. The
bounds and descriptions above can divide each of these deliveries further.
[Held Deliveries](#held-deliveries) describes how they follow each other.

A definitive refusal of a batch's size, for its bounds or for its descriptions, advances no
sequence: the sender can re-encode a smaller contiguous row prefix at that unused position. Each
admitted prefix advances the channel once and transfers only its own row registrations to the
admission owner. Later refusals shrink only the remaining suffix; they never resend an admitted
prefix. A single row above the bound has a typed capacity failure. Until an admission attempt takes
ownership, the held channel gate returns an abandoned unused position, so a failed encode, an
unsendable row or cancellation during sizing cannot leave a sequence gap for the next batch. It
never returns an admitted position or a position of a different channel incarnation. If an earlier
attempt that reached the receiver had an uncertain outcome, the sender uses its existing
cancellation/reconciliation path instead of treating a later refusal as proof that the delivery was
unused. An attempt that failed before it asked the receiver for anything leaves nothing uncertain.
These cursors, attempts and acknowledgement prefixes remain in memory.

A delivery proceeds as follows:

1. The sender counts what the delivery takes of its node's total: the encoded body, a record of each
   row whose acknowledgement it forwards, and the question it asks the receiver. A batch that takes
   more than transfer work may ever hold goes in parts, each of them a delivery. The sender then
   takes the whole charge at once, as transfer work, and stores the records, only those of the rows
   this delivery carries. While its total has no room it waits, or sends fewer of the rows first
   when the charge is too large to wait for. It does so inside the delivery's channel and before the
   Arrow body is encoded, as [Held Deliveries](#held-deliveries) describes.
2. The sender leases a relay-body stream before requesting receiver capacity. This prevents a
   saturated body pool from holding a remote reservation that it cannot use.
3. The sender requests a grant over the already-leased relay connection, so held grants leave the
   management connection untouched for gossip and health probes. The grant response stays charged to
   the management memory class so a full relay memory class cannot deadlock grant refusals. The
   request identifies the delivery process, channel, sequence, encoded and logical decoded lengths,
   branch and relay, and describes every row by its ingestion watermarks and its acknowledgement. A
   batch with too many rows to describe at once goes on in parts.
4. The receiver verifies the sender process epoch and delivery order. Before issuing a grant, it
   reserves the encoded body, maximum decoded batch and scratch memory and the acknowledgement
   watches of the rows the batch registers, all as one charge, an incoming queue item, and
   capacity for the eventual terminal admission outcome. A grant it cannot issue is answered with a
   typed refusal, never with an HTTP error, and the sender decides from the refusal's class alone:
   a capacity refusal holds the delivery back, and a permanent one fails it, as
   [Held Deliveries](#held-deliveries) describes.
5. The grant remains valid until its body arrives, its sender cancels it, its sender's process ends,
   or the delivery's admission bound, the `REMOTE_RELAY_TOTAL_TIMEOUT` the delivery carries, passes:
   a sender that is slow to send the body keeps its grant. The sender transmits the exact Arrow IPC
   body over the relay pool and names the grant and both process epochs.
6. The receiver reads exactly the granted length under the reservation, records body receipt, and
   places the work in its bounded application queue. A body that finds that queue full waits for a
   place in it, as a one-way control frame does, and its stream holds the sender back meanwhile; the
   application drains the queue without waiting on the transport. The sender's cancellation or
   reset ends the wait, and the body is then not admitted. Only a queue the application has closed,
   or a node that stops admitting, refuses the body. The HTTP/2 body response confirms receipt by
   the receiving process only.
7. The application lane validates the body's Arrow IPC stream, which must hold a schema message
   of the field types Nervix carries, one uncompressed record batch that declares the field nodes
   and buffers that schema's fields take with every buffer inside its body, and the end-of-stream
   marker, and then the exact schema, metadata, branch, and record-acknowledgement count, then
   resolves the configured concrete runtime branch. Work for one channel remains ordered,
   while other channels continue independently. A payload that fails this validation never reaches
   the branch. The receiver keeps the failure as a report of `RuntimeError::DecodeRemoteRelay`
   with the typed `RemoteRelayDecodeError` beneath it, which names what the payload got wrong and
   keeps the decoder's own failure beneath that, and answers the payload's admission registration
   negatively with the whole chain rendered as the reason. A payload that carries no admission
   registration is refused the same way, with no registration to answer. Decoding uses the room the
   grant reserved for it and asks the relay budget for nothing. Once the body is decoded, the
   delivery keeps only its body, its decoded columns and its acknowledgement watches charged and
   returns the rest of its grant's reservation, the decode room it did not need, before the runtime
   takes the batch in.
8. When the branch's part of the relay on the receiving node has taken the batch, the receiver sends
   a terminal admission outcome on its acknowledgement stream to the sender, as [The Acknowledgement
   Stream](#the-acknowledgement-stream) describes. The sender can then release the channel for the
   next batch, whose grant can reach the receiver before the delivery of that outcome returns there
   and takes the channel's next position all the same, as
   [Ordering, Retry, And Reconciliation](#ordering-retry-and-reconciliation) describes. The
   acknowledgement watches of a batch that carries record acknowledgements start with its admission,
   under the charge its grant already holds for them, as
   [Bounded Correlation And Peer Owners](#bounded-correlation-and-peer-owners) describes.
9. If the send includes record acknowledgements, later acknowledgement events report downstream
   processing completion. Detached sends and subscription fan-out end at admission.

These steps expose three intentionally different outcomes:

- **Body received** means the complete Arrow body reached the receiving process.
- **Admitted** means the intended branch's part of the relay on the receiving node took the batch.
- **Acknowledged** means the downstream work represented by an attached record acknowledgement
  completed.

While admission or an attached acknowledgement is unresolved, the receiver sends coalesced progress
events through the reserved management quota. Progress is not what keeps a delivery going: no timer
on the sender declares a receiver that stops reporting gone. A delivery waits for its receiver for
as long as liveness and membership keep the receiver run that granted it, as [Liveness And
Deadlines](#liveness-and-deadlines) states, and ends only at the receiver's verdict, a permanent
refusal, its route changing, its receiver leaving the cluster, the receiver run that granted it
ending, which a connection binding a newer run of the node shows, or the delivery's admission bound,
`REMOTE_RELAY_TOTAL_TIMEOUT` (five minutes by default) from its turn on the channel to its
admission. A delivery whose receiver left before any of its sends reached that receiver is not ended
by the departure: it waits for the route that replaces the receiver, as [Cancellation And Branch
Changes](#cancellation-and-branch-changes) describes. Once the delivery is admitted, the sender
waits for an attached record acknowledgement for as long as the receiver run that admitted it lives,
as [Record Acknowledgements Follow The Receiver
Run](#record-acknowledgements-follow-the-receiver-run) describes. Progress keeps the records'
ingestors informed; it does not change the delivery outcome. For an attached acknowledgement,
progress also carries a monotonic sequence and whether all of its remaining handoff shares are
parked on `REQUIRED WAIT`. Each upstream node parks or reactivates its own attached share in
sequence order, so a domain drain excludes a parked chain across relay hops. The eventual terminal
acknowledgement still resolves every share; parking does not acknowledge the ingestor or persist an
acknowledgement. A terminal acknowledgement can reach the upstream node while it still holds its
share parked, when the receiver released the share and resolved it before reporting the release, as
a dropped entity's release of what it held does. The upstream node then reactivates its share before
resolving it, as every holder does. Admission progress carries no parked state.

Before admission the receiver reports nothing about a delivery's records: their acknowledgement
watches start only once it has admitted them. Until then the sending node holds the records on their
ingestors' behalf, so it reports them alive to their ingestors itself, every committed
`REMOTE_ACK_ALIVE_INTERVAL` (100 milliseconds by default) the delivery is still under way, whether
it waits for the relay's dispatch gate, its channel, the storage of its records, a grant or the
receiver's admission. This applies to a delivery to the relay's owner and to one from the owner to a
consumer on another node. A delivery admitted within its first interval reports nothing. When a
batch goes in parts, as [Held Deliveries](#held-deliveries) describes, the two differ in the rows a
receiver has already admitted. The relay's owner leaves them to the node of the consumer, which
reports them from then on. A producer that sends to an owner on another node answers its own share
of every row only once the whole batch is in the relay, so its node goes on reporting all of them
until then, also when the relay's unit moves to that very node meanwhile and the rest of the batch
waits there for its place. A delivery reads the interval once it waits and keeps it until it ends, as
the receiver keeps the interval the delivery carries, so a committed change reaches the next
delivery. An ingestor's `ACK TIMEOUT` therefore measures how long its records make no progress, not
how long their delivery takes to reach the next node. A record still on its way when that timeout
would have passed is not read again and emitted twice. The endings above still end a delivery: when
its receiver leaves or its granting run ends, or when its admission bound passes, it fails, and the
ingestor's retry takes over.

Progress and terminal acknowledgements share the bounded application receive queue. The application
keeps consuming progress while terminal delivery waits for queue capacity. The one-slot transport
capacity test explicitly queues progress, consumes it while sending the terminal acknowledgement,
and verifies that the channel's next relay grant is refused as busy while the first batch is
unadmitted and fits once that terminal send completes. A second one-slot test lets the first
batch's terminal outcome reach the sender's application without its delivery returning to the
receiver, and verifies that the channel's next relay grant takes its position with the queue item
and terminal capacity the first batch held.

### Waiting Until Received Envelopes Are Applied

A node answers for an envelope, such as a record's terminal acknowledgement, once the envelope has a
place in the application's incoming queue. The application applies it later, so for a moment the
sender is done and nothing on the receiving node shows the outcome yet. Whoever reads the receiving
node's state to conclude that nothing is on its way, as the settling step of a domain's stop does,
first calls `Transport::wait_until_incoming_applied`.

The call puts a mark into the same queue, behind everything that had arrived. The application's end
of the queue takes the mark itself, never handing it to the application, and does so only when the
application comes back for its next envelope, which is after it applied the ones before the mark.
The call then ends. A mark waits for a place while the queue is full, like an envelope, and holds up
nothing else: envelopes that arrive behind it are applied as they always are. The call has no
deadline of its own. It ends too when the application's end of the queue is gone, because nothing is
applied from then on. An envelope pays nothing for it.

The unit tests of `crates/interconnect/src/connection/incoming.rs` cover the order, a mark behind and
in front of envelopes and the end of the queue. The Shuttle checks
`shuttle_a_wait_ends_only_after_everything_that_had_arrived_was_applied` and
`shuttle_a_wait_ends_when_the_applications_end_goes` explore them against senders and an application
that run at the same time.

### Acknowledgement Registrations

The sender correlates the runtime admission of a delivery and every attached record acknowledgement
it waits on through a registration it places in the delivery. A registration names the waiting
entry by a number and names the run of the sending node that registered it: the node and the
discovery incarnation of that run. Every process numbers its registrations from one, so the number
alone repeats across restarts of a node, and the run is what keeps the registrations of different
runs apart.

The receiver returns every progress event and terminal outcome to the node the registration names,
carrying the whole registration back with it, on its acknowledgement stream to that node. At the
sending node, a progress event and a terminal outcome each wait for a place in the application's
incoming queue rather than being refused, and the stream that carries them reads nothing further
meanwhile. The sending node resolves an entry
only when the registration names its current run. A receiver can still be resolving what an earlier
run registered after that run ended: a record acknowledgement whose downstream work completes after
the sending node restarted is the common case. Such an outcome is rejected and logged at `debug`. It
never resolves the admission or record acknowledgement the current run holds under the same number,
so a success reported for an earlier run can never acknowledge a record, and so commit it at its
ingestor, before its own delivery completed. The earlier run's entries ended with its process, and
its ingestors redeliver the records they had not committed.

A receiver issues a grant only when the admission registration names the authenticated sending
node. Admission bookkeeping on both ends is keyed by the peer and the whole registration, so a
terminal outcome addressed to an earlier run neither completes nor retires the admission a later
run registered under the same number.

### The Acknowledgement Stream

A node returns everything it owes another node for that node's deliveries on one ordered stream:
each delivery's admission outcome, and the progress reports and terminal outcome of every record
acknowledgement. The stream is a long-lived duplex stream on the management connection, separate
from every relay body. The node opens it the first time it owes the other node an acknowledgement,
and keeps it while the management connection and the other node's target live. When that management
connection begins draining—because a kept peer returned and the relay binding is refreshed,
credentials rotated, the slot retired, or the transport is stopping—or when the connection's bound
relay owner ends, the stream closes cleanly and releases its slot immediately so the connection
finishes draining rather than waiting on an idle stream. Each acknowledgement is one frame, the
encoded resolution, charged to the management class until the other node confirms it.

The node that receives the stream applies its frames in order. It hands each to its application's
incoming queue, and for a terminal admission outcome retires the delivery's outbound admission, as
[Acknowledgement Registrations](#acknowledgement-registrations) describes. It confirms how many
frames of the stream it has applied so far with a cumulative receipt—immediately whenever no
further complete frame is already buffered in the stream reader, or coalescing up to 64 consecutive
already-buffered frames under burst arrival—so confirmations come in the order the frames were
written. Each small acknowledgement frame is length-prefixed once while uniquely owned so both its
initial write and any resend after a stream break cross in a single HTTP/2 DATA frame. A frame
waiting for confirmation holds nothing back: a node takes the next acknowledgement it owes as soon
as it has written the one before it, so the rows of a batch that a window takes in together are
reported together.

Whoever owes an acknowledgement learns that it was taken in one of two ways. The sender of an
admission outcome waits for the confirmation. The task that reports the rows of a delivery hands
their reports over with `Transport::hand_over_acknowledgement`, one after the other, and waits for
the oldest confirmation alone, since every later one follows it.

No count of requests holds an acknowledgement back, and acknowledgements never travel behind a relay
body. While the receiving node's queue has no place for the next one, it stops reading the stream,
and the stream's flow control holds the other node back. That is the only backpressure the stream
applies. What it has no room for stays with the deliveries that owe it, and so it does while no
connection leads to the other node. A peer that takes nothing therefore holds no more of the
management class than the stream's window has room for, and the next acknowledgement of each delivery
that owes it one. Those deliveries take turns, so one of hundreds of thousands of rows delays the
outcome of another by one frame and not by all of its own.

A stream that breaks is opened again as every send towards another node is sent again, as [Sending
A Request Again](#sending-a-request-again) describes: at once when a connection came since, and
otherwise after the retry back-off while the link stays. The node then sends every acknowledgement
the other node has not confirmed again, in order, before any new one. A frame sent again can reach
the other node twice. Applying it twice changes nothing: a resolution of an entry that is no longer
held is rejected and logged at `debug`, and an admission already retired stays retired. Membership no
longer listing the other node, or this node's transport stopping, ends the delivery of what is still
owed, and each waiting sender learns that its acknowledgement was not delivered, with the reason.

### Record Acknowledgements Follow The Receiver Run

The timing examples below use the default remote ACK policy. Each delivery captures the committed
alive interval, sweep interval and total admission bound together; a live update does not change
retained deliveries. Delivery-position capacity is a local node capability.
[Node Settings](node-settings.md#data-plane-runtime-policy-and-capacity) owns the options and
validation. Local progress beats, such as an emitter's and a message-error route's, follow the
committed alive interval as well: each reads it when its held work waits, so a committed change
reaches its next keepalive without a rebuild, as
[Data-Plane Concurrency](data-plane-concurrency.md) describes.

A receiver reports every record acknowledgement it holds to the node that registered it. While any
row of an admitted delivery is still waiting, one task for the delivery sends a single periodic
delivery-level keepalive (`RemoteAckOutcome::DeliveryAlive`, naming the delivery's route) 100
milliseconds after its previous one was confirmed, rather than sending one frame per waiting row.
When the registrar applies `DeliveryAlive`, it refreshes every still-pending row in that delivery's
slot under one lock. A row wakes its watcher immediately when it reaches its terminal outcome
(`Ack` or `NoAck`) or when its parked state changes (`Progress { sequence, parked }`); unchanged-parked
alive heartbeats from downstream hops are absorbed so multi-hop chains do not amplify periodic
keepalives. One task reports for all rows of a delivery, at most one delivery-level keepalive is
under way at a time, and each row has at most one report under way. Each report and the outcome is
sent until it is delivered, as [Sending A Request
Again](#sending-a-request-again) describes, for as long as membership keeps the registering node: a
send whose connection broke goes again as soon as a connection to that node can carry it, and a send
the node refused over a connection that stays goes again after the retry back-off. The alive
interval paces neither. A send waits for its connection for as long as that connection lives, so a
registering node that applies backpressure costs the report latency, never the outcome. A report
ends unsent only when the
registering node leaves the cluster, when this node's runtime stops, or when no later send could
succeed. A stopping node no longer follows membership, so its runtime's stop ends every envelope
it still sends again, a replica's acknowledgement of a checkpoint it installed or a relay admission
outcome as much as a report; a peer that stopped with it would otherwise hold that send, and what
it retains, for ever.

The receiver reports to the registering node's run as its own live view shows that run. When
another run of the node has replaced it, the receiver stops at once, because nothing in the new run
holds the acknowledgement. A run that has not yet appeared in the live view, such as one that has
only just joined, is reported to until the admission bound of the delivery that carried the
acknowledgement passes. A run the receiver has already seen live and that then drops out of its
live view, as a run that a failure detector suspects under load does, is still reported to while
membership keeps its node, since membership, not the live view, decides that a node left. The
receiver stops only once membership removes the registering node. A gap in the live view therefore
costs the ingestor neither the acknowledgement nor a resend.

The registering node waits for an admitted acknowledgement for as long as the receiver run that
admitted it lives. The delivery's grant exchange names that run by its process epoch: a grant or a
status that another run of the node answers is indeterminate, so an admitted delivery was always
admitted by the run it addressed, and each acknowledgement it carries is pinned to that run when
the delivery is admitted. A sweep every committed `REMOTE_ACK_SWEEP_INTERVAL`, one second by
default, reads what membership and the transport's connections decide about each pinned run, and
fails the acknowledgement only when membership no longer lists the receiver's node, or when a
connection has bound a newer run of it, which holds none of the earlier run's acknowledgements. A
live run that reports nothing about a record for as long as its downstream work takes, as a record
held on `REQUIRED WAIT` or by a slow emitter does, keeps the acknowledgement. Before admission, the
delivery guard resolves cancelled work and the sweep bounds an abandoned registration at the
five-minute total admission bound. The sweep counts its own passes toward that bound rather than
elapsed time, so a registering node whose own execution stalled, such as a paused container, does
not fail registrations whose admission it could not hear about meanwhile.

An idle correlation registry waits for a new registration; it schedules the next scan from the
earliest retained cohort deadline. A late scan counts once and skips missed ticks.

A failed acknowledgement resolves negatively exactly once. The sweep and report transitions use
the exact delivery generation's guard, so a terminal outcome or the delivery's own failure that
resolves it first leaves the sweep nothing to fail, and a sweep that gives it up first leaves a
later report or outcome nothing to resolve. The ingestor attempt fails with it and redelivers the
record along the current routes, so an emitter that already completed the record can receive it
again. A report or outcome that arrives after its acknowledgement failed finds no entry and is
rejected at `debug`. The failure names its cause: `node '<node>' left the cluster before it
acknowledged the forwarded record`, or `the run of node '<node>' that admitted the forwarded record
ended before it acknowledged the record`.

Every node on a record's path applies the same rule. A relay owner that routed a record to the node
of an attached consumer reports the record alive to the ingestor's node for as long as the record's
acknowledgement tree is unresolved. The consumer's node sends its outcome until the relay owner
receives it, so no outcome is lost between them while both live. When the consumer's node leaves
the cluster or its run ends, the relay owner fails the acknowledgement at its next sweep, stops
reporting the record, and the ingestor's retry takes over. Each sweep that failed acknowledgements
logs, at `warn`, one line per receiver with the number it failed.

### Bounded Correlation And Peer Owners

By default the sender has 8,192 positions for the records of deliveries and a separate 8,192 for
their admissions. One delivery owns all its record rows, with independent outcomes, in one position.
A delivery that finds every position of the kind it needs in use waits for one, and the positions
that come back go to the deliveries in the order they asked. No delivery is refused for their
number. A record can keep its position for as long as the rest of the graph takes to answer it,
while an admission needs only the receiver's decision, so full record positions never hold up a
delivery whose rows nobody waits for. The opaque acknowledgement number encodes a position,
generation and row. Resolution validates all three, together with the registrar's full discovery
identity. A position that has used every generation is sealed permanently, and the delivery that
found it takes another. Only once every position is sealed do deliveries fail, as
`CorrelationIdentityExhausted`. A delayed report, terminal reply or cleanup cannot change a
replacement occupying the same position. Unused positions are claimed on demand; only retired
positions enter the bounded free queues. Shutdown seals fresh claims and ends the waits for a
position before it scans the positions that were ever claimed, so a concurrent registrar either
occupies a position shutdown visits or finds it closed. The once-a-second acknowledgement sweep
scans the same claimed positions and no others: a share whose first claim races a sweep is seen by
that sweep or by the first one after its registration, and a node that has forwarded nothing sweeps
nothing.

Record storage and receiver ACK watches are reserved in the node's total as transfer work. One task per
admitted batch multiplexes its row watches, with a fixed charge of 1 KiB per row plus 4 KiB for the
task; a wide frame therefore does not allocate one task per acknowledgement. Pending rows report
progress every 100 milliseconds. The same committed interval keeps local emitter and message-error
acknowledgements alive while a connector request is pending, giving a one-second ingestor `ACK
TIMEOUT` multiple chances to observe progress. Record storage takes its part of the delivery's one
charge, which the delivery waits for before it encodes its body or stores anything, as
[Held Deliveries](#held-deliveries) describes; refusing it is typed and occurs before the delivery
is sent. A delivery stores the records of the rows it carries and of no other: the rows of a later
part of their batch have none yet. Cancellation before admission resolves every held share
negatively and returns its position, except that a delivery a route change carries on to the unit's
new owner, because its former one never admitted it, releases its held shares and leaves its rows'
acknowledgements to that next delivery. The records of one delivery are one allocation, so the end
of the last record returns the storage of all of them and its charge at once.

The receiver reserves a batch's watches in the grant's one charge in Data, together with everything
else the delivery needs, and takes that charge as an arriving batch while the delivery holds nothing
of the node's total. Once granted, a delivery asks for no more memory: its decoding uses the room
the grant reserved for it, and its watches take their part of the charge along. A delivery that held
its grant and then waited for more room could wait for good. While Data has no room, typically
because the watches of earlier batches are still reporting their rows, the grant itself waits, and
its sender keeps the batch, as [Held Deliveries](#held-deliveries) describes; the sender's channel
carries nothing else meanwhile, which pushes back on the ingestor that fills it. A delivery that
ends unadmitted returns its watches' charge with the rest of its grant. Each watch returns its row's
share as soon as it delivers the row's terminal
outcome, or ends because a newer run replaced the registering one or membership removed the
registering node, so room returns at the rate rows are reported rather than a whole batch at a
time; the task's share returns when the batch's last watch ends or the runtime shuts down. The
membership writer publishes immutable process identities; a watcher reports to a registering run
not yet discovered until its delivery's admission bound, keeps reporting to a discovered one while
membership keeps its node, and stops once membership removes that node or a newer run replaces it.
A terminal outcome is sent until it is delivered. This does not suppress duplicates after a run
ends: the ingestor's redelivery can repeat a record an emitter already completed.

An authenticated connection retains its peer's protocol owner. That owner alone mutates ordinary
grant, attempt, channel, admission and outbound-correlation collections. Each synchronous guard
is scoped to that peer, is released before transport waits, and follows peer then record lock
order. Runtime admission and cancellation use one irreversible atomic verdict. Peer removal or
epoch replacement cancels unadmitted records and releases transport item and terminal permits,
including when runtime still borrows an admitted intake. Its admitted verdict remains valid.
Decoded metadata keeps its memory charge until its last borrower releases it.

With incoming queue capacity `Q`, each peer holds at most `Q` grants, attempts, active channels and
admission records, and at most `2Q` outbound attempts and admission correlations. These bound the
work in flight. The channel watermarks that keep a channel's position and last outcome after its
work resolved are part of what that channel's deliveries need, so no count bounds them and nothing
forgets one to make room. Each is reserved in the receiver's total for as long as it is
retained: about 180 bytes for its entries in the peer's channel table and expiry order, plus the
text of a rejection reason it keeps. The grant of a delivery takes that charge as part of the one
charge it waits for while it holds nothing of the node's total, so a Data without room holds the
grant back, as [Traffic And Resource Isolation](#traffic-and-resource-isolation) describes. A
grant still without room when the wait its sender declared ends is answered with a capacity
refusal, and the sender holds the delivery back and asks again, as
[Held Deliveries](#held-deliveries) describes. The outcome the delivery records takes that charge
when its channel has no watermark yet, and returns it when the channel's watermark already holds
one. A cancellation that fences a position the receiver never granted takes the same charge. It
waits for room for as long as its sender keeps the query open, and only a closed budget leaves it
unrecorded, answered `Unknown`, so its sender asks again. A rejection reason's text is the one
charge that does not wait: when the class has no room for it, the watermark keeps the rejection
without it: the outcome is what reconciling the channel needs, and its reason only explains it.
[Capacity Planning](./capacity-planning.md) describes sizing Data for the channels
a graph keeps between two nodes.

A watermark is forgotten only once its retention has passed since it was last recorded or consulted,
and never while its channel has a batch outstanding. Its retention is twice the longest
`REMOTE_RELAY_TOTAL_TIMEOUT` among the deliveries whose outcomes it recorded, so it outlasts every
request a sender can still make about one of them. Forgetting a channel raises the retired-channel
floor of that retention to the channel's incarnation. A sender process creates its channel
incarnations in increasing order, so every channel the owner forgot lies at or below the floor of
its retention, and a channel the sender opens afterwards lies above every floor. Each request
carries the timing its delivery captured. A request for a channel the owner holds neither a
watermark nor an attempt for, whose incarnation lies at or below the floor of a retention at least
as long as its own delivery's, is answered as an earlier position of a retained channel would be:
its grant is refused as retired, and status and cancellation return `Retired`. A delayed or repeated
request for a forgotten delivery identity concerns a delivery its channel recorded, so it is never
admitted again, however late it arrives, and its sender learns that the outcome is no longer known
there. A channel its sender opened before a forgotten one, and that the owner never saw, is refused
the same way only when its delivery captured no longer a budget: such a delivery ended, with a
margin of its own budget, before the forgotten channel's retention passed, and its sender handles
the refusal as any retired delivery and reopens the channel under a fresh incarnation. One whose
delivery captured a longer budget, as a delivery that started before an `ALTER CLUSTER SET` lowered
it did, can still be held back by backpressure and is admitted. Each floor is reserved in the
node's total, 32 bytes, and stays only while no floor of a longer retention lies at or above it,
so an owner keeps one floor in steady operation and one more for each budget whose channels it
forgot below a newer channel of a shorter one. The floors and every retained watermark end with the
peer's bound process epoch.

A receiver that has never opened a channel refuses a nonzero continuation as `channel_unopened`,
before reserving a body, and answers its status and its cancellation as `Indeterminate`. It holds
nothing of such a delivery, and no request that still reaches it can open the channel at that
position, so the answer is final and records nothing. A node that returns as a new run before
membership removes it answers this way for the channels its earlier run held, and the sender's wait
for the earlier run's outcome ends there.

The sender then tells two cases apart. A delivery that no run can have admitted, because none of its
sends handed its body over or because the run that took the body answered that it refused the batch,
keeps its payload and its ACKs under its existing channel gate, opens a fresh channel at sequence
zero and is retried within the original admission deadline. A delivery whose body an earlier run
took without deciding it ends as indeterminate at once, and its channel reopens under a fresh
incarnation: only the run that ended could have told whether it admitted the batch. A retained
channel still requires its exact next position, and a forgotten channel still returns `Retired`,
unless the continuation captured a longer budget than every delivery that channel recorded. No floor
covers such a continuation, which was never granted, so it is refused as `channel_unopened` and
reopened the same way.

If the receiver's body stream breaks before the complete body arrives, it records `BodyInterrupted`
as a terminal pre-admission outcome. A later grant or cancellation of that exact position returns
the typed outcome, so the sender can distinguish it from a runtime rejection and from a body whose
admission remains uncertain. The sender retains the batch and its record acknowledgements under the
channel gate, waits at its captured retry cadence, and offers it at the next sequence position
within the original admission deadline. A cancelled producer or an expired deadline stops that
retry. The receiver never admits the interrupted position, and a repeated grant for it returns the
same outcome. This typed outcome is part of the one wire contract and requires the fingerprint in
the authenticated handshake to change with it. A later receiver run's interruption verdict cannot
decide a body an earlier run may have admitted. That earlier outcome remains indeterminate and the
sender does not replay it. The same pre-admission outcome applies if the sender resets a complete
body while it is still waiting to enter a full application queue; the receiver has not delivered
that body. A receiver that gives a batch back, because another node owns its unit by a newer graph
than its sender follows, records the typed outcome `OwnedElsewhere` for that position in the same
way. [Cancellation And Branch Changes](#cancellation-and-branch-changes) describes when it does and
how the batch goes on. If the sender's cancellation reaches the receiver before it classifies a
broken body, the `Cancelled` outcome also proves this position admitted nothing. A live sender
retries that held batch at the next position; a cancelled producer or channel ends without a retry.

Lost terminal replies remain reconcilable while their watermark is retained. Every attempt and
outbound correlation keeps the retention of its own delivery: twice the
`REMOTE_RELAY_TOTAL_TIMEOUT` that delivery captured, ten minutes at the default five. A channel
watermark keeps the longest retention among the deliveries it recorded. The receiver learns each
budget from the timing its sender captured, never from its own committed value, so a delivery that
started before an `ALTER CLUSTER SET` keeps the retention it started with, a delivery that starts
after it takes the new one, and a channel opened after it is kept for the new one alone. Live
admission reports renew a retained attempt, and a grant, status or cancellation request that
consults a watermark starts its retention again. A sweep reclaims each item once its own retention
has passed without progress or reconciliation, and passes at one tenth of the shortest retention it
must honour: the committed one and that of every item it retains, sixty seconds at the defaults. A
delivery or cancellation that brings a shorter retention wakes it. The sweep forgets a watermark the
same way, raising the floor of its retention, and passes over the watermark of a channel with a
batch outstanding. A sender rotates a channel once it has carried no batch for the smallest total
admission budget its deliveries on that incarnation captured, at most half the retention of the
channel's watermark, so the sweep forgets a live channel's watermark only well after its sender
stopped using that incarnation. `nervix_interconnect_relay_channel_watermarks` shows how many watermarks a
node retains. Authentication before gossip membership permits discovery, while relay operations
wait for live membership: a grant that such a peer asks for is [held back](#held-deliveries) until
membership lists the peer. An owner still awaiting membership ends after twice the installed
committed `REMOTE_RELAY_TOTAL_TIMEOUT`, ten minutes by default, and closes its bound intake
connections. Routing publication holds one relay owner for each peer the node keeps; normal frame
and ACK operations use retained owners rather than a node-wide shared-map guard.

### Asking For A Batch

A delivery asks its receiver for one batch, or for one part of it, at a time, and an ask is one
whole. Everything it takes belongs to that one question and goes back when the receiver refuses it.
An ask takes what it needs in one order:

1. A position for the records of its rows, when the source of some row waits for an answer.
2. A turn towards the receiver. A node has as many turns towards a peer as it keeps relay streams to
   it, two connections of 64 streams. A peer whose endpoint is not known yet has none.
3. A position for the receiver's decision.
4. The encoded batch, when another ask for the whole batch still has it or is encoding it now.
5. One charge of relay memory for the stored acknowledgements, the encoded body and the encoded
   request together, less a body that another ask already pays for.

One job then encodes the body and the request, the acknowledgements are stored, and the sender asks.

Each of these waits is first come, first served, and nothing that ends one of them waits for the ask
that is waiting. An ask waits for relay memory while it holds none of it, and one that has its
memory waits only for streams and for the receiver's answer. So deliveries can together want more
than the class has, and they take it one after the other. A receiver that takes nothing ties up its
own turns and no more, and asks for other nodes go past it. An ask waits for its record position
before it has a turn that a delivery without acknowledgements could use, because that position can
depend on how long a whole graph takes.

The first in line for relay memory takes every byte that comes back, so it holds up everything
behind it. Some of that has to finish before the memory comes back: rows this node took from another
node keep their part of it until they are answered, and evaluating them can need a little more. An
ask therefore waits in the line only for what comes back without any such work, and that is what the
node takes to decode one batch: `--execution-relay-decoded-bytes` and
`--execution-relay-scratch-bytes` together. Several rows that need more than that are asked for only
when the class has room for all of it at once. Otherwise the delivery asks for half of the rows, and
halves them again until their charge finds room or is small enough to wait. Nothing of the refused
ask is sent, and the parts go one right after another. A single row waits for whatever it needs,
because it has no smaller part.

All of these waits lie within the delivery's one admission bound. Each also ends when the delivery's
channel ends and when membership removes the receiver, and an ask that is given up returns whatever
it had. Once the receiver has the whole body, the sender keeps the stored acknowledgements and the
two positions until the decision, and nothing of the encoded body or the request. An ask whose
answer was lost keeps all it has and is repeated as it was.

An ask can be too large for its own node. The encoded batch or the encoded request outgrows the
node's `--execution-relay-encoded-bytes`, or all of the ask together needs more relay memory than
the whole class has, which no wait would give it. Nothing of such an ask is sent. The delivery asks
for half of the rows instead, as it does when the receiver wants fewer. Only a single row that large
fails: as `ExceedsEncodedLimit` for its encoded form, as `RowAboveDescriptionLimit` for its request,
and as `ExceedsRelayMemory` for the whole ask, with the budget's typed `AdmissionError` beneath it.

A batch above the whole class goes in parts that follow each other, because this node could not keep
the records of all its rows at once. A part has no more rows than have their records in what an ask
may wait for in the line, and at least one. The delivery asks for the next part once every row of
the one before was answered, whatever the answers were, and the memory of their records is back.
Until then it keeps the rows and the turn on its channel, so no later batch of the branch passes it,
and nothing else: no position, no turn towards the receiver, no relay memory, no place in the line
for it and no permit of a dispatch gate. How long the graph behind the receiver takes to answer a
part does not count towards the delivery's admission bound: each part has a bound of its own, and
the wait between two of them ends only with the last of these records, the delivery's channel or
this node. A part that fails fails its own rows and those after it. The rows before it are the
receiver's.

### Held Deliveries

A delivery is held back rather than failed while the total on either end has no room for it at the
moment, because that lack of room ends as the node's other work resolves.

A refusal of a batch's size, by receive bounds or by a request that describes too many rows, creates
no receiver attempt and holds nothing back. The sender can ask for fewer rows at the same unused
channel position. If one row cannot fit, the current delivery's unadmitted suffix fails; an admitted
prefix retains its acknowledgement owners. A later fitting delivery can reuse the unused position.
Producer submissions are not route-buffer boundaries: rows from separate submissions can be
collected into the same branch delivery under `FLUSH EACH`.

A delivery that needs more than all of the receiver's Data is not held back, because no room that
returns would be enough for it. A batch with very many acknowledged rows is one, since each row adds
a watch to its charge. The receiver refuses its grant as `row_descriptions`, and the sender goes on
with half of the rows at a time. A part that is still too large is halved again. The refusal names
no size, so it stops no row the receiver's bounds allow, even one that holds most of the batch's
data. It shapes this delivery alone, and the next one on the channel is asked for whole.

A delivery can also need room that only the receiver's own batches in parts can give back. The
receiver sends such batches too, and the way of their rows can lead back to it. For example, node-1
sends a batch in parts to a relay on node-2, and an emitter on node-1 publishes what node-2 makes of
it. node-1 keeps the records of the rows it sent, and holds the unsent rows of the batch in Data,
until they are answered, which is once they are published. A delivery that brings them back and
waited for that room would wait for itself. A node therefore tracks whether it currently has batches
in parts (`RelayPartsMemory`, which counts the records of their unanswered rows and what a part on
its way holds beside them). While that count is nonzero, it compares each incoming delivery of
several rows against the free room actually left in Data beside what the node currently holds
(taking the larger of Data's total and the parts count). When the delivery needs more than that
free room, its sender hears `row_descriptions` at once and goes on with half of the rows, as above.
When a node has no batch in parts, a full Data total is ordinary backpressure and the delivery waits
whole unless it exceeds Data itself.

The receiver asks for fewer rows in this way only while free Data still exceeds the fixed minimum
charge of a smaller part of that delivery: `--execution-relay-decoded-bytes` and
`--execution-relay-scratch-bytes` together, the channel watermark, and one row's acknowledgement
watch when every row registers an acknowledgement. When free Data is at or below that floor, not
even a single-row part could fit, so the delivery waits whole instead of splitting, no longer than
its `REMOTE_RELAY_TOTAL_TIMEOUT`.

A receiver refuses a grant for capacity when Data cannot reserve the body, the largest
decoded batch, decode scratch and the acknowledgement watches of the batch's rows, when its
application queue has no item left, when the capacity it keeps for terminal admission outcomes is
taken, or when the delivery's channel still has an
unadmitted batch. A node whose application no longer takes what its transport receives, as a
stopping node's does not once its relay intake ended, refuses every new grant the same way: it could
only take the body and refuse it. Its peers hold their batches back meanwhile, and the run that
replaces the stopping one takes them when the node returns before membership removes it. The grant
request is itself reserved in Data, as an arriving batch, while the receiver reads and decodes it. A
request Data has no room for yet waits for that room like the grant it asks for, for as long as its
sender lets the receiver hold the grant, and is then refused for memory. Every other refusal is
permanent
for the grant that asked: its sender epoch, body length or admission registration is wrong, its
content conflicts with what its delivery identity was first granted with, its channel was never
opened, its sequence is out of order, its admission registration is already active, or it has more
rows than the receiver takes at once. The refusal
crosses the wire as a typed `RelayGrantRefusal`, never as an HTTP status or text, and the sender
decides from its class alone. A permanent refusal fails that grant at once. Two of them leave the
batch deliverable all the same: a definitely unadmitted `channel_unopened` continuation can open a
fresh channel as described above, and a batch refused as `row_descriptions` goes on in parts.

A receiver that does not list the sender's node as a live member yet holds the delivery back too.
Every node lists the others in its own time. One that starts, or that was frozen or cut off and
returns, can therefore connect to another node and ask it for a grant before that node lists it. The
receiver reads the request, gives the relay memory it was read under back, and goes on with the
grant as soon as membership lists the sender. What makes membership list the sender crosses the same
connection, and a request that was read leaves it the connection's whole receive window. The
receiver waits no longer than the sender lets it hold a grant, 2.5 seconds at the defaults, and then
answers `Retired`. That is no verdict: the receiver knows nothing of what this sender sent it
earlier, so it cannot say that it refused the batch. The sender asks for the same position again
after its next wait. Two Shuttle checks over the production owner,
`shuttle_a_grants_wait_for_membership_is_never_missed_when_its_sender_is_listed` and
`shuttle_a_grants_wait_for_membership_is_never_missed_when_its_owner_ends`, race what ends that wait
with the wait.

A capacity refusal holds every delivery back, a routed, owner-ingress or subscription fan-out one
alike, and so does a send that fails in transport while its receiver stays live: neither has a timer
of its own. The sender asks for a grant again after a wait that starts at 25 milliseconds, a quarter
of the committed `REMOTE_ACK_ALIVE_INTERVAL`, and doubles after each further failure up to 2.5
seconds, twenty-five alive intervals, so a held delivery notices that room returned at most that
late. Each ask leases the delivery's streams again and sends the question the delivery wrote once,
unchanged, which the receiver reads and decodes again; after its first few seconds a held delivery
therefore asks at most once every 2.5 seconds, and each ask holds one of the four admission streams
the management connection reserves until it is answered. A held sender keeps its encoded body, its
question and its channel, and holds no grant and no memory on the receiver. The hold ends when the
receiver grants the delivery, refuses it permanently, leaves the cluster, or the delivery's route
changes or its admission bound passes. A subscriber node that holds a subscription's batches back
holds their branches back with them, as a `BLOCKING` session that does not read does: the batch on
its way waits for the node, the batch after it keeps its place in the branch's part of the relay,
and the branch's senders wait behind it, while other branches go on. A held subscription fan-out
also ends once the subscription interest the owner sees published no longer lists that node for the
relay, as when the node's last subscription to the relay is deleted: nothing there takes the batch
any more. The owner gives that delivery up where it stands, without waiting for room on the node,
and the transport asks the node to cancel whatever the delivery started there. The publication puts
each index in place before it announces it, and the owner marks the announcements it saw before it
reads the index, so no withdrawal is missed; the production-owner Shuttle check
`shuttle_a_withdrawal_racing_a_relay_owners_wait_is_never_missed` races a withdrawal with that wait.
A subscriber node that falls silent is not taken off that list by gossip alone. It is held for until
it answers or has failed this node's probes for `NODE_UNAVAILABILITY_TIMEOUT`, so a node that is
only frozen or overloaded for less than that loses no row. The owner cannot tell it from a crashed
node meanwhile: a crash of a subscriber's node therefore holds the branches whose batches that node
was to read until the node is found unavailable. The relay's other readers take what those branches
already hold, and other branches go on.

A sender takes everything a delivery holds of its own node's total as one charge, as transfer work
(within Data and the Transfer Extra, and the Quiesce Extra while a quiesce holds the sending unit),
while the delivery holds nothing of the total: the delivery's encoded body, the records of its rows'
acknowledgements, and its question, the grant request that names the delivery's position, admission,
body length and rows. The question's length is counted before the charge without keeping its bytes:
positions and registrations are integers of a fixed width, so a delivery's questions about the same
rows all take as many bytes, and a question about some of them takes no more. A question longer than
this node writes in one message, `--execution-relay-encoded-bytes`, takes room for only that much:
it is never written whole, since its batch goes in parts and each part's question fits that room,
which the question that did not fit leaves untouched. The charge waits in the total's order inside
the delivery's channel, so the deliveries of one channel keep their order, and no step after it
waits for room. The records are stored in their part, the body is encoded within its part, and every
ask sends the question the delivery wrote once, the asks after a capacity refusal included, so a held
delivery asks again however full the node's total is of other work waiting for room. A body that
needs more than its part gives the whole charge back before anything is stored, and the delivery
waits for a charge its body fits. A body the batch's previous destination encoded is kept for the
next one only while the rest of that destination's charge finds room at once; otherwise it goes back
before the delivery waits. A delivery that moves to another position or admission, after an
interrupted body, a cancelled admission or a reopened channel, writes its next question into the
room the last one held, and a delivery asked for in parts writes each part and each part's question
into the rooms of its whole body and its whole question. Such a room comes back to the delivery, not
to the total, once the transport lets go of the bytes it sent from it, so no other work takes it in
between, and that wait ends with the delivery's channel or bound. Ending the delivery's channel, by
evicting its branch or retiring its route, ends the wait for its charge without storing anything and
hands the shares it was given back to the delivery, which resolves them negatively. While a route
change being installed retires the route of a live branch whose producer still runs, the delivery
instead releases those shares and its rows go on to the unit's owner on the new route with their
acknowledgements undecided, as [Cancellation And Branch Changes](#cancellation-and-branch-changes)
describes. A charge still without room when the delivery's bound passes fails the delivery as
`AdmissionTotalTimeout`, with `BudgetExhausted` beneath it.

The head of the line takes every byte that returns, and everything behind it waits. Some of the work
behind it can hold memory itself and need a little more before it gives any back. The rows this node
took in from other nodes are the usual case: each keeps its watch until the row is done, and
evaluating what becomes of it takes room of the same total. A large charge at the head would wait
for those watches, and the evaluation would wait behind it, so neither would move until the
delivery's bound passed. A delivery therefore waits only for as much as returns without any such
work. That is what the node takes to decode one batch, `--execution-relay-decoded-bytes` and
`--execution-relay-scratch-bytes` together, 48 MiB at most: every grant took it in addition to the
watches, and gives it back once its batch is decoded.

A delivery of several rows with a larger charge takes it only while transfer work has room for all
of it at once. Otherwise the sender halves the rows until their charge finds room at once or is
small enough to wait for, and sends the first of them. It halves rows whose body is longer than it
encodes for one message, `--execution-relay-encoded-bytes`, in the same way, however much room there
is. The others follow in deliveries of as many rows, halved again whenever so many are too much for
one. All of them go along the same channel in the order of the rows, take their own charge each, and
share the batch's one `REMOTE_RELAY_TOTAL_TIMEOUT`. None waits for the records of the one before it.
When one of them fails, the rows the receiver admitted before keep their outcomes, and only the
others fail. So a node with room sends the batch whole, and a busy one sends as much of it as it can
without holding up what has to finish first. A single row cannot be divided: it waits for its charge
whatever its size, and fails when its body alone is longer than the sender encodes.

No room that returns would be enough for a charge larger than transfer work may ever hold (Data plus
the Transfer Extra). The sender therefore counts what a batch takes before the batch asks for any of
it, and sends a batch that takes too much in parts. A batch with very many acknowledged rows is one,
since each row adds its record. Two parts of a batch are out at once, so a part has as many rows as
have their records, for every node the part goes to, in half of the memory a delivery may wait for.
With 1 GiB of memory and the default settings that is about 87,000 rows for one receiver, and with
3 GiB or more about 260,000. A part's body and question come on top, so a part that is too much for
one delivery is halved as above. A batch that only just fits still goes whole.

Each part is a delivery of its own. It passes the relay's gates, reads the current route, takes its
turn on the channel, takes its own charge and has a `REMOTE_RELAY_TOTAL_TIMEOUT` of its own. The
second part follows the first right away, because a row can need the one after it before it is
answered. The first record of a correlated pair does, for one, and the cut can fall between the two.
Each later part goes once the records of either of the two parts before it returned, which is once
its receivers reported the outcome of every row of that part. The rest of Data stays free meanwhile
for what other nodes send this one, the parts' own rows on their way back included, and this node
asks for no more rows at once than fit there. Until then the rows after the two parts hold no gate,
no channel and no transfer room. They have no place in line either, where they would keep back
everything behind them, the grants included that the answers to the parts can need.

They wait for as long as rows of the two parts are answered, however slowly that goes. When a whole
`REMOTE_RELAY_TOTAL_TIMEOUT` passes without an answer to any of them, the rest of the batch fails
with `PartsUnanswered`, which names a node that owes answers, and the relay or producer goes on with
its next batch. The rows that are out can then need some that lie further back than the next part,
and those would wait behind them for good. The wait takes no longer than the records do. They end
with their rows' outcomes, because the receiver's run ended, or because this node stops. The wait of
a producer's batch also ends with its producer.

The ingestors of the rows that wait hear meanwhile that the rows are still in hand. On the way to a
relay's owner, the node reports the rows of the earlier parts alive as well, until the last part is
admitted. The owner reports a row only until it answers it, while the batch's producer answers for
all of its rows together, once the last one is in the relay. A row the owner answered early would
otherwise go silent, and its ingestor could read it again. The node goes on reporting every row when
the rest of the batch follows its unit to a new owner, on this node or another. A relay's owner that
hands a batch on in parts answers for the rows of each part as soon as their consumers admitted
them. So it reports only the rows after that part. It does so too while a consumer on its own node
has no room for the part, or an earlier batch still holds a channel the part waits for.

A part that was admitted stays delivered, whatever happens to the parts after it. When a part on its
way to a relay's owner is refused or cancelled, its rows that the owner did not admit and all rows
after them fail, or go on to the unit's owner on the new route, as those of a whole delivery do.
When a part from a relay's owner to its consumers is refused, only the rows of that part fail, and
the rows after it go on as the relay's next batch does.

What keeps the answers to the parts waiting therefore keeps the rest of their batch waiting: an
emitter's long flush interval, or a `REQUIRED WAIT` dependency. That holds for the rows of one batch
as it does for the rows of several, whose records share the same total. Where consumers hold rows
for longer than `REMOTE_RELAY_TOTAL_TIMEOUT` before they answer any, raise that parameter, or give
the sending node more room in Data and the Transfer Extra (`--execution-graph-memory-bytes`,
`--execution-data-memory-bytes`, or `--execution-transfer-extra-bytes`), which lets it send larger
batches whole.

One five-minute bound, the committed `REMOTE_RELAY_TOTAL_TIMEOUT`, covers the whole delivery:
taking its charge, holding its grant, and waiting for its admission. It is the operator's ceiling
for the delivery, not a liveness timer. A delivery still held when the bound passes fails: an
ingestor in `MODE NO ACK` loses its rows and an acknowledged ingestor delivers them again.
[Ingestor loops while a delivery is held](./connector-contract.md#ingestor-loops-while-a-delivery-is-held)
describes what a held delivery means for the ingestor that produced it.

The parts that a receiver or a long description asks for share that one bound, because they
go one after another within one delivery. A receiver grants a part only while it has room for the
watches of its rows, and the watches of earlier rows return their room as those rows are reported. A
node with little relay memory therefore takes a batch of very many rows about as fast as it reports
them, and the bound has to leave time for that. When it passes before the last part is admitted, the
parts admitted until then stay delivered and only the other rows fail. An ingestor that then reads
its whole batch again repeats the delivered rows too.

A receiver keeps a granted delivery's reservation until the branch's part of the relay has taken the
batch, which waits for its place there while a reader of the branch has not taken the batch before
it. Two nodes that deliver to each other could therefore pin each other's Data: a place on one node
becomes free only through a delivery to the other node, which holds that delivery back because
deliveries that wait for places there fill its Data. A received batch therefore returns the decode
room of its grant as soon as it is decoded, keeping only its body, its decoded columns and its rows'
watches charged. Such a cycle then needs the decoded data of the deliveries waiting for places,
together with the encoded bodies of held senders, to fill Data on both nodes. The five-minute
admission bound ends it, failing the held deliveries. The rows of a batch that went whole can also
come back to its sender in one delivery that needs nearly all of Data, of which the records of those
rows keep a part. Such a delivery waits for itself, and the same bound ends it.

A batch counts as held relay work on the receiving node from the moment that node admits it, which
is the moment it enters the branch's part of the relay there. It counts first as a batch in transit,
until its sender was told and the delivery's own share of each row is answered, and then once for
each reader that has not taken it. So a concurrent alteration cannot overlook work between a
producer and the relay's owner, or between the owner and its readers. A batch that waits to enter is
still its sender's and counts there. The relay already accepted a batch that its owner routed here,
so that batch passes a hold that waits for the relay to empty, since the relay empties by handing it
on. Only a hold that replaces the readers here keeps it waiting, unadmitted, until they are
replaced.

`nervix_interconnect_relay_grant_refusals_total` counts the refusals a node answered and the ones it
received, by direction and reason; a rising count of capacity refusals received means held
deliveries are waiting for the receiver's room. Its reasons `receive_bounds` and `row_descriptions`
count the refusals after which a sender goes on with smaller parts.

### Ordering, Retry, And Reconciliation

A delivery identity combines the sender process epoch, receiver process epoch, channel incarnation,
and channel sequence. The receiver also records the expected content for that identity. Repeating
the same identity with different content is rejected.

After a connection loss, the sender first reconciles with the same receiver process. If the body was
already received or the batch was admitted, the receiver returns that known state and the sender
does not resend the body. Sequence watermarks reject reordering and duplicate enqueue. A receiver
keeps a channel's watermark while a batch granted on that channel is unresolved, and for the
channel's retention after the watermark was last recorded or consulted by a grant, status, or
cancellation request, so ordinary reconnects can still reconcile. That retention is twice the
longest total admission budget among the deliveries whose outcomes the watermark recorded, ten
minutes at the defaults. A sender channel that has carried no batch for the smallest total admission budget its
deliveries on that incarnation captured, five minutes at the defaults, counted from when it opened
or from its last batch, opens a fresh incarnation for its next batch. That rotation is shorter than
the retention, so a channel its sender resumes still finds its watermark, and no batch carries an
incarnation opened longer before it than its own delivery's total admission budget. A consultation
refreshes retention under that peer's protocol guard, together with its sequence decision.
Independent peers have independent guards. A watermark is forgotten only once its retention has
passed, as [Bounded Correlation And Peer Owners](#bounded-correlation-and-peer-owners) describes;
a sender whose late request reaches a channel forgotten that way is answered `Retired` and reopens
the channel under a fresh incarnation. It treats the delivery as indeterminate if a run was handed
its body, and otherwise sends the batch again on the reopened channel.

A delivery has something to reconcile only once one of its sends started an exchange: a send
records that start immediately before it registers the delivery's outbound attempt and sends the
grant request, the first step a receiver can act on. A send that ends or is abandoned earlier, while
it still waits for a connection to the receiver, leaves no attempt there. The sender keeps that
record across every send of one delivery (`RelaySendProgress`), with the process epoch of the
receiver run its latest exchange addressed: that run holds the delivery's attempt and admits it if
anything does. Only the sender's task touches the record, so it takes no lock. When a delivery
ends without any of its sends having started an exchange, the sender asks the receiver nothing: the
delivery fails as never having reached that node, and the channel's next delivery takes its unused
position. The record also names the run a send hands the delivery's body to, from immediately before
the body leaves until that run answers that it refused the batch. While it names a run, only that run
can decide the delivery. While it names none, no run can have admitted it, which is what lets the
sender open a fresh channel for the batch when a new run refuses the earlier run's channel, as
[Bounded Correlation And Peer Owners](#bounded-correlation-and-peer-owners) describes. For the same
reason such a batch is never indeterminate, whoever is asked about it and whether an answer comes: a
receiver that knows nothing of the delivery gets the batch again on a fresh channel, and a batch
whose receiver answers no more counts as unadmitted, so it can still go to another owner.

The [relay reconciliation and receiver-restart simulations](./interconnect-simulation.md#relay-reconciliation-and-cancellation)
check this boundary through the production authenticated connection. They lose the reply after an
Arrow batch reaches the receiver, reconnect to the same process or restart it, and require
reconciliation within this retention contract and an indeterminate result against a new process
epoch. The three-node `relay_consumer_restart` Cucumber scenario restarts the node that runs a
relay's consumer while the relay's owner holds a batch for it, and requires that batch and the
batches of every other branch to arrive exactly once. A second scenario holds the restarted
consumer's first health round, with the relay owner's node unknown to its gossip, until the
consumer holds the owner's batch for admission, and requires that round to keep the owner's node
live and the batch to arrive.

Each attempt carries the channel and admission identities it was granted under. Once the receiver
has delivered an attempt's terminal outcome, it retires that same attempt: it advances the channel
watermark and releases the attempt, its channel occupancy, and its admission without rebuilding
either identity or looking the admission up again.

A sender continues a channel as soon as the outcome of its batch reaches it, so the grant for the
channel's next position can reach the receiver before the delivery of that outcome has returned
there, as when the receiver's task awaiting that delivery's reply runs late on a loaded node. A
sender asks for a channel's next position, by its grant or by its cancellation, only once it holds
the outcome of the position before. Such a request therefore proves what the returned delivery
would: when the receiver still retains the attempt before it and that attempt's outcome is decided,
the request retires the attempt, recording its outcome in the channel's watermark and releasing its
capacity before the request reserves its own, and then takes the next position. The delivery's own
return then finds nothing left to retire. A request for the next position while the batch before
it is still unadmitted finds the channel busy, and one that skips a position remains out of order.

Relay attempts, grants, watermarks, admission state, and record-acknowledgement owners are in-memory
hot-path state. A receiver process-epoch change therefore makes an unresolved delivery
indeterminate. The transport does not replay it automatically against the new process. If the
ingestor's policy calls for another attempt, that attempt opens a new channel incarnation and is a new
delivery identity.

### Cancellation And Branch Changes

Cancellation and runtime admission compete through one atomic transition. A cancellation that wins
before admission permanently fences that delivery identity, including when cancellation reaches the
receiver before the original grant request. If admission has already won, cancellation returns the
known admitted result and does not undo work handed to the runtime.

Every channel belongs to the branch's part of the relay on the sending node: at the relay's owner
the part has one for each node that reads the branch, and on any other node one to the relay's
owner. Removing or evicting the branch ends the channels of its part with it. Producers of one relay
on one node share the part's channel for a key, and when a single ingestor, reingestor or processor
ends its own branch, only that producer's work still waiting for admission is cancelled. A sibling
producer can finish a delivery in flight and keep sending through the channel. The part of a relay's
owner stays until what it already accepted is delivered. When a removed branch's key appears again,
its new part opens fresh channels at sequence zero. An ended channel's watermark stays on its
receiver, reserved in its total, for the retention that [Ordering, Retry, And
Reconciliation](#ordering-retry-and-reconciliation) describes. A burst of returning branches costs
no channel its position: a thousand branches that expire after a pause and then return open a
thousand new channels, and their grants each reserve a watermark's charge. While Data has no room
for them, their senders hold the deliveries back until the watermarks of the channels that ended
expire or other work returns room.

A committed forced ownership change also ends every channel along a relay route it replaces. The
local graph installer installs the next route first, while it holds the relay's gates, and then ends
the former one, which interrupts the admission wait of its senders. A delivery to the former owner
whose sends never started an exchange, typically because each was still waiting for a connection to
a node that stopped, left nothing on that owner. It ends at once, releasing its channel position
without a cancellation request, and its producer delivers the rows again to the unit's owner on the
route the installer put in place, so they arrive there exactly once. A producer whose own branch
ended meanwhile fails those rows instead, as it fails its other work still waiting for admission.
Membership can also remove the former owner before this node installs the forced change, so that
such a delivery learns its receiver left while the route that names it is still in force. If that
owner was not handed the delivery's body, the delivery is not failed then either, even though it may
have asked for its grant already: it releases its channel position and its channel, holds no
dispatch permit that the installer or any other change would wait for, and waits until the
installation replaces its route, until a forced-recovery swap on this node arms deferred lost-owner
handoff for that unit, until membership lists the former owner live again, as a voter that returns
within the failover grace keeps its work, or until its admission bound passes. When a
forced-recovery swap arms deferred lost-owner handoff, unadmitted rows destined for the departed
owner are handed over to the relay's services on this node (`DeferredOwnerDeliveries`) so the
producer finishes immediately without stalling upstream swap stages, and the relay's drainer
delivers them once in per-branch FIFO order as soon as the swap publishes the replacement owner.
Otherwise its producer delivers the rows to the unit's owner on the current route, which is the
returned owner when the route never changed, and only the admission bound or this node's own stop
fails them.

A node that stops awaits no such route: when every node stops, failover publishes none, and the
node's save would wait for it without end. Once the node's intake closes, a delivery that finds its
owner gone, or already waits because of that, fails its rows at once, as work that reaches a peer
after that peer saved is negatively acknowledged; see [Saving What The Node
Holds](shutdown.md#saving-what-the-node-holds). A delivery whose exchange with the former owner had
started uses the same cancellation operation, asked again until the former owner answers or
membership removes it. Its admission bound does not end the asking, because whether a live receiver
admitted the rows decides whether anything is lost. The forced change follows the cluster's loss
verdict on that owner, which membership need not share: while the packets this node sends the former
owner are lost and every other link works, gossip still lists the owner live, and no answer comes.
The installer therefore ends the route of each unit whose owner it moves as one whose node was given
up, and a delivery along such a route also ends, still unconfirmed, once this node's own health
probes of the former owner's run fail, the evidence placement acts on for a run recorded lost. It
gives its channel position back, so the installer never waits for an owner the cluster replaced and
this node cannot reach, and its cancellation guard goes on cancelling it on the former owner in the
background. A former owner this node still reaches answers as before. An admitted result keeps the
receiver's record-ACK obligation. A confirmed cancellation says that the former owner admitted none
of the rows and no longer can, so it is not a failure of the rows: their producer delivers them
again to the unit's owner on the published route, exactly as it does the rows of a delivery that
never reached the former owner. A live owner that [runs no
graph](./control-plane.md#a-node-that-runs-no-graph) gives back everything it was sent this way. The
same holds for an unconfirmed delivery whose body no run was handed. Only an unconfirmed delivery
whose body the former owner was handed fails its held record ACKs for ingestor retry, with possible
replay duplicates. The automatic replay contract does not change. The gates stay closed until the
local swap is complete, so no sender opens a channel along a route the change replaces.

Each node installs a route change independently, so an ingress batch can reach a unit's new owner
before that node installed the change, or the former owner after that node has. The batch's ingress
route therefore names the newest committed runtime revision known to install the route its sender
followed: the one that made the route, or a later one that kept its owner. A receiver that does not
own the unit compares it with the revision of its own route and with the newest one it has applied
in full:

- While neither reaches the sender's, the receiver is the node behind. It holds the batch under its
  existing grant until the change is installed here, within the delivery's admission bound and while
  the sender keeps the delivery open. It then admits the batch if it owns the unit, and gives it
  back if it does not.
- While its own route names a member the transport has removed, it holds the batch in the same way,
  because the failover that replaces that member is still to come. It does so as well while the
  relay's execution has just begun here and no route is installed yet.
- Otherwise the sender is the node behind, and the receiver gives the batch back at once. A part
  that a change replaces delivers what it has left before it stops, so a batch held until its sender
  has its next route could keep that route from being installed.

A batch given back ends its admission as `RelayAdmissionStatus::OwnedElsewhere`: the receiver holds
nothing of it, and this position cannot admit it any more. No row fails for that. The sender keeps
the batch and its turn on the branch's channel, holds no dispatch gate and no room on the receiver,
and waits until its own route stands under a later revision than the one the batch named. Another
route has then taken its place, or the sender's node has applied a later revision that keeps it. A
revision that leaves the relay's domain as it is installs no route, so the sender reads the newest
revision its node has applied as well. The batch then goes along the route in force and names that
later revision, so two nodes that follow different graphs never pass a batch to and fro. The wait
ends with the delivery's admission bound, and at once when the sender's node stops or the batch's
producer ends. It also ends at once while an installation of the sender's node in that domain waits
for work in hand, because the installation brings the next route only after that work, and the work
can stand behind this batch. In each of these cases the rows fail. Such a wait arises where a node
catches up on a change it had missed, ends an entity a statement drops while it works, or stops the
domain's whole execution. A coordinated change commits once the parts it ends hold nothing, so its
installation has none ([Dispatch-gate
engagement](data-plane-concurrency.md#dispatch-gate-engagement)).

Two such holds never wait for each other: a receiver holds a batch for a revision it has yet to
install, while every delivery its own node still has on its way names an earlier one. No delivery
holds a dispatch permit while it waits, so neither a held batch nor one that was given back keeps a
gate from closing. A route no committed revision installed names none, and its receiver has nothing
to wait for.

### Consumers That Leave The Receiver

A relay's owner decides who reads a batch as it stores the batch in its branch's part. The sender
first waits for its turn there. It then takes a dispatch permit, reads the local and remote reader
sets, divides the batch's acknowledgements among them, stores the batch and gives the permit back. A
swap closes the gate and waits for existing permits before it changes those sets. A sender that has
its turn and finds the gate closed keeps the turn through the hold, and stores its batch for the
readers the swap published. In particular, an attached sibling on the old destination cannot
acknowledge a batch while another attached consumer moves to a new destination before the owner
selected routes for that batch. A routed delivery that reaches a node while that node's swap
replaces the batch's readers waits there, unadmitted, until the swap is over. A delivery on its way
to another node holds no permit on the sending node, so two nodes that swap at once never wait for
each other.

The receiver admits a routed batch by handing it to the readers the delivery names, as they run on
the node at that moment. An owner routes an attached batch to a node because its schedule places an
attached consumer of the relay there. During a partition transition, a unit retained only to hold
old branch state takes no new input and is not a remote consumer route. A retained single unit does
not become a whole-relay destination for the new partition units.

A consumer can leave the node after the owner routed the batch: a forced recovery moves every
runtime node off a node that application health or gossip judged unavailable, including one that is
still running. The node stops the moved consumer when it applies the published schedule. The time
between the owner's choice and the hand-over can be long, because the delivery waits for its place
in the branch's part of the relay on the receiving node.

When a relay keeps its owner during forced recovery, the swap withdraws its removed remote consumer
routes and then waits for the deliveries under way on them to settle. If the owner's probes cannot
reach the old destination, an already-started delivery stops waiting for its admission answer.
Cancellation continues in the background. An indeterminate admission fails the held record
acknowledgements so the ingestor can send the records again. A destination still serving the unit
keeps its settlement obligation, including when its acknowledgement mode changes. A reachable former
destination can still settle deliveries it had begun receiving.

When forced recovery takes the owner itself from a node that still runs, the swap there keeps the
departing owner's delivery routes open until what its parts hold has been handed on. Before it stops
or holds anything, it withdraws every destination of those routes: the nodes of the relay's
consumers and those of its subscribers. A delivery to one of them ends in the same way once the
destination has failed the node's own probes for `NODE_UNAVAILABILITY_TIMEOUT`, so the owner's end
never waits for a node that only membership still lists. Fewer failed probes do not end it, neither
while it is on its way nor while the owner asks what became of it. A node that wakes after it was
frozen may see its first probes fail although no other node is gone, and what its parts hold would
be lost.

That node also lists every other one as gone until it hears from each again. By then it may already
have the schedule that takes its work away. An owner that stays refuses a batch at once when
membership lists a consumer's node as gone, until [Loop-Free Graph
2-01](https://app.clickup.com/t/1k5v1m79b6x) gives it a wait. The owner that leaves keeps such a
batch, as long as that node was not handed its body, and delivers it once membership lists the node
live again. The other node may not list this one again yet either, and then [holds the delivery
back](#held-deliveries) until it does. The owner gives the batch up when that node has failed the
probes for the whole `NODE_UNAVAILABILITY_TIMEOUT` or is no member of the cluster any more, when the
route ends, when its own node stops, and when the delivery's admission bound passes. A subscriber's
node gets no such wait.

A routed batch that names an attached consumer the receiving node does not run is refused before its
admission when none of the readers it names is there. When another reader it names is there, that
reader gets the batch, the admission stands, and the receiver answers the batch's record
acknowledgements as failed. Either way the owner fails its ingestor attempt. The ingestor then
redelivers the record along the owner's current routes. The receiver never reports an attached
record acknowledged when an attached consumer the batch was sent for did not take it, so an attached
record cannot be committed at its ingestor without that consumer having completed it. A detached
consumer that is gone does not count as missing.

When an internal reconfiguration leaves an active, non-dropped consumer (processor, emitter or
reingestor) assigned to no cluster node (`owner=-`), the relay's owner does not omit it and
acknowledge the batch as done. Instead, `fanout_owner_batch` drops its relay hand-on permits and
pauses via backpressure on the relay's unplaced-consumer watch while keeping the batch's
acknowledgements alive. Releasing those permits lets schedule installation (such as `UNCORDON NODE`
placing the consumer again, or `DROP` removing it) acquire the relay dispatch gate without
deadlocking. Once every consumer of that relay unit is placed again, the owner re-acquires hand-on
and delivers the original held batch once, without data loss for `MODE ACK` or `MODE NO ACK`
sources; on a partitioned relay, only units whose consumer is unplaced pause while sibling placed
units continue flowing. If teardown stops the relay owner (`owner_stop`) while a batch is paused
for an unplaced consumer, the owner fails the batch's acknowledgements with
`RelayRefusal::ConsumerUnplaced` so acknowledged sources keep their position and redeliver after
restart. A consumer removed by `DROP` is withdrawn from the unplaced set, so its records still
release as done.

## Parametrizer Partition Decisions

Each scheduled parametrizer partition has one owner; [Execution
Units](partitioned-branches.md#execution-units) describes the unit. A route that computes a new branch key sends
one typed place request to that owner while retaining its one source record and acknowledgement.
The owner serializes these requests, chooses any capacity removal, persists its registry revision,
and publishes the removal and creation in one immutable branch-table revision. Every node that runs
a unit of the domain keeps one view of that partition's table, and so does the node of an entry
point that has asked the owner for a place. The owner takes the first from the domain's schedule.
Other nodes that can hold something of a branch do not follow the owner, and no request waits for
them: [What a branch has in motion](data-plane-concurrency.md#what-a-branch-has-in-motion) says how
the owner asks a node that only listens for input, and who tells a node with sessions that a branch
ends.

The owner tells these followers of a revision before it answers the request that caused it. A
`branch_publication` request carries the news on [command slots of its
own](#traffic-and-resource-isolation), because the owner sends it while other placements and activity
reports wait for the owner. A single change names the revision it follows, and a follower takes it
only into that revision. Whatever the follower did with the news, it answers with the revision of
the owner's table it holds then, or that it holds none.

The owner keeps the last revision each follower confirmed in this way, and nothing but the
follower's own word moves it. A follower whose node started again holds no table, so it refuses the
owner's question about its idle branches, and the owner then counts it as having confirmed none. A
follower that confirmed the revision before a change gets the change alone. Any other follower that
is behind has missed something. The request the owner was serving ended before the news was out, an
answer was lost, the follower's node restarted or it was out of reach. The change alone would leave
that out, so the follower gets the complete table instead: with the owner's next answer, or, when
nothing else happens, with the owner's next expiry scan or snapshot, whichever comes first. A
follower out of reach is passed over and stays behind. Its return wakes the owner, so it gets the
table as soon as membership lists its node again, with no other answer or scan to wait for. A follower
that fails does not keep the news from the others. An owner that restarted or took the partition over
has a confirmation from nobody, so each follower gets the complete table before any single change.

A follower cannot tell from its own table that it missed something, least of all when its process
stood still meanwhile. So a unit that restored branches [has the table
confirmed](branch-owned-runtime.md) before it ends one that the table does not name. It sends the
owner a `ConfirmTable` request with the revision its node holds, or with none. The owner answers once
the node holds the owner's present table: at once when the node had confirmed that revision, and
otherwise after the node took the complete table as above. The request makes the node a follower if
it was none. It travels on a shared command slot, because its answer can wait for what the owner
tells its followers. For the same reason the answer shows that no round is still telling them about
a branch the asking node's table names, so a unit asks as well before it [offers a key to another
unit](data-plane-concurrency.md#keys-whose-records-never-arrive). A node also asks this way when a
branch left its partition during a change of the partition count and [none of the node's tables shows
where it went](data-plane-concurrency.md#partition-transitions-and-key-claims). While a unit needs
the answer for branches that the node's table may lack, a page of a [state
read](./state-inspection.md#when-the-schedule-changes-during-a-reply) that waits to list the
partition's branches shares the same question. A [statement that changes
state](./data-plane-concurrency.md#state-changes) asks this way too, once for each unit it goes over,
whether or not anything on the node says that the table may be outdated.

An owner tells its followers that a branch drains before it tells them that the branch left because
a claimant took it over. The removal of a branch that did not drain before ends the branch. An owner
that goes on from its stored registry during a change cannot tell which of its branches a claimant
took over. When it ends a branch outside its place, it sends both decisions in one change.

A live node may hold no part of the partition although the schedule names it, because it [could not
build the committed graphs](control-plane.md#a-node-that-runs-no-graph) and runs none. It answers
the owner's news, and every question about a partition, with a typed refusal that says so, for as
long as its own progress record does. A refusal of any other node says nothing about the time to
come, so whoever got it asks again. No answer of the owner waits for a follower that runs no graph,
as none waits for one out of reach. Only [the forget of a moved
key](data-plane-concurrency.md#partition-transitions-and-key-claims) can wait for either of them, if
it may keep state of the key. The owner goes on telling such a follower of every change, and looks with
each expiry scan or snapshot whether the follower runs graphs by now. A follower that does gets the
complete table then, unless it has read that table by itself and lacks only the change.

The owner stores its registry before it sends a complete table, because a follower gives up the state
of every branch the table no longer names. The follower then reads bounded pages from the owner's
immutable published view and installs a complete replacement only after every page names the same
start, revision and total. The replacement supersedes a higher revision too: an owner that restarted
continues from its stored registry, which can be behind what a follower last saw. A replacement never
takes back news that reached the follower while it was reading. The follower then reads again, and
fails if the owner has moved past the revision it had announced. Each page uses at most half of the
configured command payload limit; the other half covers the enclosing reply and its accounting. The
owner serves these pages without taking its placement lock, so it can answer while waiting for the
node to finish. A follower also reads them without any news. A page of a [state
read](./state-inspection.md#when-the-schedule-changes-during-a-reply) asks for the table it waits
for, because the owner of a quiet partition would send it only with its next scan or snapshot.

The start of a table says where the owner's present run went on: from which revision of the
registry, at which domain time, and in which stored history. A follower that held the table of
another run learns from it [how a branch
ended](data-plane-concurrency.md#what-a-branch-has-in-motion) that the new table does not name: the
partition had removed it, or lost it with the former owner. A single change carries no start,
because it belongs to the run whose table the follower holds.

An entry point reports each accepted batch with its key, the incarnation of the branch it counted the
batch in and the domain time of its acceptance. That is the only report that refreshes a branch. An
incarnation the owner no longer serves, or one that is draining, refuses the report, and the entry
point places the key again.

The owner decides that a branch is [drained](data-plane-concurrency.md#what-a-branch-has-in-motion)
from what the nodes tell it:

- `ReadWork` asks a node about a page of branches, each named by its key and incarnation. The node
  answers for each whether it has heard that the branch drains, whether something the branch accepted
  or made by itself is in motion there, how many holds it has taken, and when the last accepted one
  ended. The request says that the node follows the owner, whose table then tells it how the
  branches stand. A follower without that table refuses as not ready, and the refusal names the
  parametrizer. To any other node the request says that the branches live, or that they drain, and
  such a node gives back whatever table it had. The request also lists the partition's reorderer and
  window-processor units on that node. One that starts again gets back [the rows it
  held](processors.md#held-rows-when-a-node-is-lost) or any due window result, so the node refuses
  as not ready, and names the processor, until all of them have restored their branches.
- a `Drain` decision in a table publication tells every follower that a branch starts nothing new.
  It is distinct from `Release`, with which a partition gives a key up to the partition that claims
  it.
- `Finished` tells the owner of draining branches whose last work on the sending node has ended. The
  node sends it again until the owner answers, and an owner that was installed since asks about every
  draining branch by itself.
- `Ending` comes from the node that hands a relay's rows on. It tells a node whose sessions got such
  rows that their branch takes nothing new any more, so a blocked session there lets them go. The
  partition's owner tells the same nodes with a `ReadWork` whose answer nobody uses.

Each list of names uses at most half of the configured command payload limit, like a table page. A
relay delivery names its branch's incarnation and whether its rows came from input or from the branch
itself, so the receiving node counts it in the same branch before it admits the delivery.

The protocol also carries requests that take only an already drained place, and withdrawal of a
request whose entry point stopped. The ownership-handoff poll interval supplies the retry cadence
after an owner becomes unavailable.

Three requests change what one branch lifetime records about a WASM processor's guest state: the
processor unit that commits a reset of the branch asks the owner to record the generation the reset
began, and the processor unit that raised a refused lifetime asks it to admit the refusal's recovery
attempt and later to settle it. Each names the branch's lifetime, the owner answers one whose
lifetime ended without changing anything, and it saves its registry and publishes the changed entry
as a `Record` decision of the same lifetime before it answers. Every table revision and page carries
each entry's record. [WASM State And Recovery](wasm-state.md#generations) owns what the record
means.

An owner whose partition a planned move is taking to another node decides nothing from the copy of
its registry to the end of the move ([Moving a parametrizer
partition](data-plane-concurrency.md#moving-a-parametrizer-partition)). It refuses places, activity
reports and claim steps as not ready, with the moving unit and its node as the subject. The refusal
ends the request at once, so a move keeps none of the Commands slots that other partitions' requests
need. A partition whose claim is refused this way refuses the place that needed the key with the
same subject and adds its own node. The requester holds its record and asks again when its
own node or that claiming node installs other partition services, or when the moving unit's node
releases the hold of a move ([Following Handoff Releases](#following-handoff-releases)).
Withdrawals, table pages and a follower's progress on a draining branch are taken as before, since
none of them changes the registry.

## Membership, Consensus, And Bulk Transfer

Gossip carries membership-scoped state: node identities and endpoints, prerequisites, admission
verdicts, committed cluster parameters, termination and subscription interest. A member's published
state can change while its incarnation stays live. Application readiness travels through
[progress reports and queries](#application-progress), and clock installation through
[receiver attachments](#domain-clock-progress). Neither becomes a per-revision gossip key.

Membership reconciliation checks the live runs, interconnect addresses and prerequisite records
that can change an admission. A subscription-interest update leaves those inputs unchanged and
does no consensus work. The leader publishes its verdicts into gossip when it judges the runs,
even while it is waiting for a learner's replication. A node withdraws its verdicts when it
stops leading. Gossip carries a verdict or withdrawal to the joiner on its regular rounds.

Cluster membership gossip uses management discovery capacity. It discovers topology and incarnations
but does not replace application health checks. Chitchat decides what each gossip message carries,
and the interconnect carries each message as one exchange in the Management class. Chitchat budgets
each message that carries state, a SynAck or an Ack, to the largest IPv4 UDP payload, 65,507 bytes,
whatever transport carries it: the message type, the sender's digest and the state delta fit that
budget together, and the 3-byte header Chitchat writes before them, its magic number and protocol
version, comes on top. It gossips state larger than one message over several rounds, one message per
exchange. The gossip bound is the largest message Chitchat builds, 65,510 bytes, and both peers hold
an exchange's payload to it. The management event is 68 KiB so that the largest exchange, that
payload with its typed request fields and envelope, travels as one management request; a node
refuses to start when its management-event bound cannot carry the largest exchange, encoded as a
send encodes it. Every SynAck and Ack therefore fits one exchange. A Syn carries the sender's digest
and the cluster identifier, and fits too, because [The Largest Membership](#the-largest-membership)
bounds the digest and a cluster identifier has at most 128 bytes. The sender refuses any message
above the bound and logs it at `warn`, because Chitchat discards the error of a reply it cannot send
and builds the same reply again on the next round. A node that cannot take an exchange answers with
a typed refusal rather than text: the message exceeds the gossip bound, the sending node could not
be registered as an outbound peer, or its gossip receiver has shut down. Chitchat hands each
outgoing datagram to a four-message queue for that destination. One worker per destination drives
its interconnect requests in order, each waiting for its peer while liveness keeps the peer and its
connection; a slow or unreachable peer therefore holds only its own destination's queue, never the
gossip loop or its exchanges with healthy peers. A full destination queue drops its newest datagram,
and the next gossip round retries. Closing the transport cancels queued work and exchanges in
flight.

The node needs its gossip server to learn which peers are live. If the server ends before cluster
teardown intentionally stops it, the node records whether it returned or failed. The end starts a
[fatal shutdown](./shutdown.md#fatal-shutdown) with one deadline for the whole process, including
when the node has already begun an ordinary stop.

### How Gossip Judges A Peer

Each node judges its peers for itself, from the heartbeats that reach it through gossip. A node
raises its own heartbeat on every gossip round and on every gossip message it handles, and its
digests carry the newest heartbeat it knows of every run, so a newer heartbeat reaches a peer
through whichever member has it, usually more often than once a round. A node that learns a newer
heartbeat of a run measures the time since the run's previous one as one interval, and at the end of
each of its own gossip rounds it judges every run it knows.

A judgement compares two times. The silence is the time since the run's newest heartbeat. The usual
interval is the mean of the run's newest intervals, smoothed so that the first few of them do not
decide it alone: Chitchat adds five assumed intervals to the ones it measured. It divides the
silence by the usual interval, a ratio it calls phi. The run is live while phi is at most the phi
threshold, and dead once phi is above it. A run with no measured interval is not live, and a run
judged dead loses its measured intervals, so it is live again only once new ones are measured.

Nervix sets every value of this detector, so no default of Chitchat's decides how a peer is judged:

| Value | Set to | What it decides |
| --- | --- | --- |
| Phi threshold | 8, fixed | How many of its usual intervals a run may be silent before it is dead |
| Sampling window | 1,000 intervals, fixed | How many of a run's newest intervals its usual interval is the mean of |
| Assumed interval | Ten gossip intervals, 5 s by default | The interval the smoothing adds five times |
| Longest interval | Twenty gossip intervals, 10 s by default | A longer gap between two heartbeats is not measured as an interval |
| Dead-node retention | 24 hours, fixed | How long a dead run stays in gossip |

The threshold and the window are fixed rather than settings. Both count a run's own intervals, never
time, bytes or anything a host, a network or a workload sets, so they hold at every gossip interval,
and every node judges the same silence by the same rule. The two intervals derive from the gossip
interval, as [Node Settings](node-settings.md#the-prerequisite-list-is-closed) describes.

A run that stops therefore leaves a peer's live set after eight of its usual intervals, at the next
gossip round. A run that was heard at least once every gossip round for some minutes leaves within
nine gossip rounds of its last heartbeat, 4.5 seconds at the default gossip interval. A run that has
only just begun leaves later, because the assumed intervals outweigh its own. Every run leaves
within 161 gossip intervals, about 80 seconds by default, because its usual interval is always below
the longest interval. A run's window takes 8,000 bytes until the run leaves gossip.

### The Largest Membership

A cluster has at most 316 members. That is how many members one gossip digest describes when each
has the longest name and the largest gossip address there are, and the leader admits none beyond it,
as [Prerequisites At Join](node-settings.md#prerequisites-at-join) describes.

A Syn and a SynAck start with the sender's digest: a two-byte count, then an entry for each node it
describes. An entry names the node by its name, generation and gossip address, and gives its
heartbeat, last collected version and newest version. It takes 41 bytes plus the name for an IPv4
address, and 53 plus the name for an IPv6 one, so a node with a 128-byte name and an IPv6 address
takes the most, 181 bytes.

Chitchat keeps a digest to 57,314 bytes: the 65,507-byte message budget less the message type's byte
and an 8 KiB reserve that a SynAck's delta and a Syn's cluster identifier share. A SynAck therefore
always has room for a delta, whatever its digest holds, and building a message never fails for its
size. When not every node fits, the digest describes the member itself, the nodes it considers live,
the nodes it has not assessed yet, and then the runs it considers dead, from the latest death, and
leaves the others out, the oldest dead runs first. When the live nodes alone do not fit, each digest
describes a random part of them. A node left out of a digest keeps its state; only its presence in
that message is missing. A delta shares the states of live nodes before those of dead ones, and a
member whose own digest leaves nodes out shares only the nodes that this digest or the peer's
describes.

The largest membership is (57,314 − 2) / 181 = 316 members. Shorter names and IPv4 addresses take
less of a digest, and the room they leave is for the runs that ended: a run stays in digests for half
of the 24-hour dead-node retention, 12 hours, as does the previous run of every restarted node and
the run of every newcomer the leader refused. They count against no membership limit, and a digest
with no room for all of them leaves out the oldest first.

The leader refuses a newcomer, and only a newcomer, once the membership has its largest size: it
counts the voters and the learners, so a member that returns and a learner that catches up are never
refused. It reports the refusal once while it holds, at `warn`, and its verdict on that run stays
until the run leaves gossip, as a verdict on an incompatible run does; the next run of the node is
judged again.

Incoming exchanges take one bounded queue between the interconnect handler and Chitchat, which
reads it as its socket. The node capability `--gossip-receive-queue-capacity` sets how many
datagrams it holds, 1,024 by default. Each holds at most the 65,510-byte gossip bound, so the
queue retains at most its capacity times that bound. A full queue holds an exchange's answer until
Chitchat takes a datagram; the sender's worker for this node waits for that answer, its destination
queue drops what it cannot hold meanwhile, and the next gossip round retries.

A key a node deletes from its gossip state, such as a withdrawn subscription interest, admission
verdicts or licensing connectivity, stays a tombstone for the node capability
`--gossip-tombstone-grace-period`, 60 s by default, so peers learn of the deletion before Chitchat
collects it. A peer whose view of that node is older than its last collected tombstone receives the
node's whole published state again, in place of the deltas it missed.

Each node's Chitchat live set is its own [failure-detector estimate](#how-gossip-judges-a-peer). An
isolated peer can remain listed live until its missing heartbeats are observed, even after its links
stop carrying requests; application probes provide the separate signal that eventually makes its
work eligible for failover.

Chitchat wakes the node's membership task whenever any live member's state changes, including every
key a member publishes. The node's own probes wake it as well, when another set of member runs is
present than before: subscription interest, described below, follows them too. The task republishes subscription interest, prerequisites and routes from
each value it receives, and compares the value's live set with the one it saw before. It keeps that
set as its own state, keyed by node name with the highest incarnation listed live for it, so an old
and a new incarnation that are briefly both live count as one member. Only a node that joined, left,
or became a new incarnation produces an event: the task logs it at `info` with the node and its
incarnation, and offers it to the sessions attached to the node as a `Membership` notice, such as
`node 'node-3' left` or `node 'node-3' restarted (incarnation 1793845627114630656)`. A value that
only changes published keys, such as subscription interest, offers nothing. The node's own run is
its first member, so it never reports itself joining. The task offers each event on a bus whose
one subscriber, the relay of session notices, republishes it as exactly one notice, so the bus
holds as many events as the session notice backlog, `--session-notice-capacity`, and has no option
of its own. A relay that falls further behind logs how many events it skipped at `warn`.

Chitchat continues to select known dead peers for exchanges during its 24-hour dead-node retention
period. When application health has retired one of those peers from the outbound pool, a gossip
exchange reinstalls its known route before sending. The replacement connection still authenticates
the peer's node identity and advertised endpoint. This lets a node with no configured bootstrap
seed contact retained peers again after a partition heals; the returning exchange restores gossip
membership, after which application health and Raft reconciliation use the current advertisements.

Admission to consensus membership requires an available interconnect endpoint. A discovered node
without one is not an admission candidate, so it is neither added as a learner nor promoted to
voter, and it becomes eligible on the round that publishes an endpoint this node accepts. The leader
also admits a candidate only when its published prerequisite record is one the leader can read and
is compatible with the record of every live voter whose run it accepted, and only while the
membership is below its [largest size](#the-largest-membership); it logs a candidate it leaves out
for one of those reasons once while the reason holds, at `warn` for a record that cannot run beside
a voter or for a full membership and at `debug` for a record not yet published. It publishes its
verdicts on the live runs it judged under the gossip key `admission_verdicts`, as [Prerequisites At
Join](node-settings.md#prerequisites-at-join) describes. The client and web-console advertisements
are independent of admission: a node joins, votes, and leads with either of them unavailable.
Membership replaces the recorded address of an existing member when its advertised endpoint changes.
A returning voter remains a voter, while a learner still waits to catch up before promotion. The
recorded address is a startup contact hint; live Raft traffic uses authenticated discovery by node
identity. A node removed from membership stays out until it returns with a newer incarnation.

Discovery does not flatten a joint Raft configuration into its voter union. Membership
reconciliation first finishes the recorded uniform target, including an interrupted removal,
before considering further discoveries. `SHOW CLUSTER STATUS` exposes whether the effective
membership is joint and whether it is committed; the
[consensus chapter](consensus-storage-and-replication.md#follower-catch-up-and-learner-promotion)
defines those observations and their quorum meaning.

A redirect to the leader names only the advertised endpoints discovery has established. A client
redirected during an election that has not yet observed the new leader's client endpoint receives
the leader identity without a redirect target rather than a guessed address, and retries until an
endpoint appears. [Leader Discovery, Redirect, And
Reconnect](./client-session-protocol.md#leader-discovery-redirect-and-reconnect) defines how
clients follow it.

Terminal teardown closes the gossip exchange path before it asks the gossip loop to stop. Closing
the path first cancels destination workers and their queued or in-flight requests, so a peer that is
itself stopping cannot hold teardown until an exchange deadline.

Session subscription interest also propagates through gossip. The key encoding is private to the
cluster layer: whenever the live-node state watcher changes, or the runs that this node's own probes
find present, each node rebuilds an immutable index from domain and relay to the interested node
incarnations and advertisement versions and publishes it through `ArcSwap`. An index that equals the
published one is not announced again. A relay owner loads that snapshot and performs borrowed domain and relay
lookups, so per-batch remote fan-out neither formats a gossip key nor waits on the gossip mutex.
Subscription creation waits for the exact subscriber incarnation and at least the current interest
key's gossip version to appear in the published index of every node that may own the relay before it
reports success: every node gossip calls live, and every node that is
[present](#application-health-and-availability) though gossip lost it. It therefore also waits for a node that
has just crashed, until that node is found unavailable.
The creating subscription holds its lease while capturing that version and waiting for visibility.
After withdrawal and reopening, an
advertisement from before the withdrawal cannot satisfy this handshake, even when the subscriber
node has not restarted. A withdrawal disappears from fan-out when the next gossip state snapshot is
published.

The index lists the interests of every node gossip calls live. It also lists those of a run gossip
no longer calls live while this node's probes find it present: peer health observed it, or it is a
member's recorded run that answered this node before, and its probes have since not failed for the
whole `NODE_UNAVAILABILITY_TIMEOUT`. Such a run is listed by what it last advertised, which Chitchat
retains. Gossip gives a silent run up within a few seconds, sooner than the cluster finds it
unavailable, and may lose one that still answers every probe. Leaving its interests out would make
relay owners skip its subscribers, with nobody told. Three rules bound this:

- A run gossip hears replaces every earlier run of its node, whether or not it subscribed again.
- A run that advertised it is terminating is listed only while gossip hears it. A planned stop
  withdraws the node's interests as its sessions end, so nothing is held back for a node that left.
- A withdrawal made while gossip does not hear its node takes effect once gossip hears it again.
  Until then the node receives batches it has no subscription for, and discards them.

The process identities published beside the index, which acknowledgement watchers read, stay those
gossip calls live. The production-owner Shuttle check
`shuttle_an_answer_racing_the_membership_tasks_wait_is_never_missed` races a run's first answer,
reported by either kind of probe, with the membership task's wait for it.

A node advertises interest in a relay exactly while at least one of its session subscriptions
holds a lease on it. Every subscription takes one lease before it attaches and releases it exactly
once, when it is withdrawn, abandoned before it was announced, or ended by its relay, so any
number of subscriptions from any number of sessions share one advertisement and the last release
withdraws it. Each write of the advertisement reads the lease count while it holds the gossip lock
that orders the writes, so the last write always matches the count: a release that finishes late
cannot withdraw the interest of a subscription that attached after it. The count per relay is
exported as `nervix_session_subscriptions`. [Row
Subscriptions](./client-session-protocol.md#row-subscriptions) defines what the subscriber's node
does with the batches this fan-out delivers.

Consensus separates traffic according to the progress it protects:

- heartbeats, pre-votes, votes, leadership notifications, linearizable runtime-admission reads,
  and other small control exchanges use management capacity
- each leader-to-follower log uses one ordered duplex stream on the replication pool
- runtime-state descriptions, catalog listings, acknowledgements and ownership handoff control use
  the remaining replication capacity
- streamed runtime checkpoint bodies use the bulk connection's `transfer` slots
- consensus snapshots use the bulk connection's `snapshot` lane

The ordered append stream can keep multiple batches in flight while preserving follower order. Its
consensus-level window bounds a follower to 16 outstanding batches and 16 MiB of unacknowledged log
data. Each batch stops at 256 entries or the 1 MiB byte target. The consensus adapter confirms an
initial previous-log boundary through management before admitting its data, so a newly elected
leader can locate a lagging follower's prefix without transferring rejected data batches over a
slow link. Heartbeats and elections remain on management capacity, so a full append window does
not block leadership traffic.

The consensus adapter obtains its first append request before opening the duplex transport. This
lets the caller's retry and cancellation gate pace a setup attempt even when the transport refuses
it immediately because its target left or its quota is full. The transport still reports that typed
failure without a retry loop of its own. Ended input opens no connection. Leading empty requests
use the management heartbeat operation, including a finite probe that ends before data is ready;
its answer preserves the previous-log match, conflict or higher vote. If the first nonempty
request has a previous-log identity that a preceding empty request in this input has not confirmed,
an empty management check verifies it before opening replication. Its commit position is capped
at the checked prefix; the original data request retains its complete contents. A rejected or
incompletely matched prefix returns its result without opening replication. The beginning of the
log needs no preceding-entry check. After confirmation, the first data request is submitted once
after the follower accepts the stream headers. Empty commit updates following that data remain
ordered on the same duplex stream. The data request's one setup bound, the stream's own
`--raft-append-idle-bound` (five seconds by default), starts after the caller gate and covers both
its prefix check and stream admission; it is a Raft replication timer, not a transport deadline.
Caller-supplied leading empty probes retain their heartbeat-derived deadline; that soft TTL does not
constrain data setup.

Elections begin with a pre-vote exchange. A voter asks whether a quorum would accept its next term
before it persists that term or becomes a candidate. A restarted voter whose log is stale, or whose
discovery connections are not ready yet, therefore cannot advance the term and tear down the healthy
leader's replication streams. Pre-vote requests use their own typed management operation and apply
the same authenticated-origin check as vote requests.

A follower bounds the same stream from its own side. It keeps at most four decoded batches resident
at once, each charged to the commands and replication budget from the moment it is decoded until its
Raft core answers it, which happens only once the batch has been appended durably. A follower that
reaches the bound stops reading frames, so the leader's flow-control window closes and it stops
sending rather than growing the follower's memory. Decoded batches belonging to a stream the leader
has already torn down are released with that stream instead of staying queued behind it.

The append stream opens within that same bound. A follower answers a batch only after appending it
durably, so the leader does not time out individual answers. While a batch is outstanding, it ends
the stream only after `--raft-append-idle-bound`, five seconds by default, in which no answer
arrived and the follower's flow control accepted none of the leader's bytes. That bound is
independent of the heartbeat interval, which still sets the deadline of each heartbeat.

A process restart does not admit ownership-sensitive runtime execution from its recovered local
state. The restarting node sends `raft_runtime_admission_read` to the leader through the reserved
management admission capacity. The leader performs a strict Raft `ReadIndex`, which confirms its
authority with a quorum and returns the inclusive committed log boundary for the read. A follower
then waits until its own state machine has applied that exact log ID before it reads the coherent
domain, clock-authority, and schedule state used to install runtime execution. The application
discards any runtime-state snapshot taken before this proof.

Admission retries on transport, leadership, and quorum failures without depending on a domain or
schedule notification. Consensus, discovery, administration, shutdown, the interconnect listener,
and configured application listeners continue running during the wait. Runtime routes remain
absent, so listening connectors cannot hand payloads to recovered graph execution. The proof is
process-start admission only; connectivity loss after admission does not revoke execution.
The coordinator of a backup `WITHOUT PAUSE` takes the same strict read to confirm that its domain
did not change while its owners captured it ([The Live
Cut](./backup-and-restore-architecture.md#the-live-cut)).

Resource archives and runtime-state snapshots use streamed bulk responses with an exact declared
length. Consensus snapshots use bounded begin, chunk, and finish operations on the same isolated
bulk connection. Receivers stage and validate the artifact while releasing HTTP/2 credit chunk by
chunk. At most one receive window of a response is in flight toward its receiver. The stream's
Transfer reservation backs that window and the buffers it uses to handle a chunk.
[Resource Versions And Bindings](./resource-versions.md#publication-and-transfer) defines when a
node fetches a resource archive and how it verifies and records the fetched version.

Backup state capture uses typed drain, staging room, capture, inventory, fetch and release
operations.
Inference backup capture uses the inferencer descriptor and tensor-value inventory kinds. Their
archive paths are typed at assembly; the descriptor precedes its raw values and binds their exact
length and digest. Restore uses the existing streamed installation inventory and authority for both
the scheduled owner and replicas, with the inferencer schema and model fingerprints in placement.
The one wire-contract fingerprint changes with these two capture kinds. The leader reads
the admitted work of every live node and every node the domain's schedule assigns its work to
through a management-class drain request, which starts a force-flush generation on a node only
while that node holds admitted work, and requests a separate confirming force-flush round after
all nodes appear quiet. The leader sends a management-class capture request with its coordination
identity and applied cut revision to the scheduled primary of every placement whose state the
archive captures, then reads each node's management-class inventory of staged sections. A cut
refuses before it sends a request when the cluster does not report one of those nodes live, or when
the schedule places an entity whose state the archive captures on no node, so a scheduled owner is
never silently left out of an archive. A capture request's deadline is the remaining
budget of the domain's cut rather than a fixed request deadline, because an owner stages its share of
the domain's state before it answers; a `WITHOUT PAUSE` capture, which asks its owners again when
the domain changed meanwhile, takes the default cut budget for all its attempts. A
receiver waits for its state machine to apply that revision, with no bound of its own because the
cut's budget bounds the whole capture, installs its current runtime plan, and rechecks the sending
leader before it captures. A closed applied-state authority refuses the capture; a follower that
is still applying the cut does not produce an archive from earlier state.
A capture request never waits for disk room, because the domain may be paused while it is answered.
An owner that cannot stage its share within the room it promised the backup, or within what its
staging area has free, answers that it has no room now and keeps nothing. The coordinator then gives
back what every node keeps for the backup, and asks one node after another for the room it needs
with `backup_reserve_capture_room`. That command alone waits for room, on slots of its own, before
the next domain is paused. [How A Backup Takes
Room](./backup-and-restore-architecture.md#how-a-backup-takes-room) owns the steps.
A captured section is fetched over a
bulk response on the pool's shared stream and admission: the inventory declares its path, length,
content kind and digest, and the leader writes the stream into the archive's files and verifies it.
The leader takes the room of an owner's whole share before it opens the first of these streams, so
no stream waits for disk room. The owner keeps a staged section only for the coordinator process
that requested it and serves it in 1 MiB reads. When the coordinator's fetch of a domain's sections
ends, whether or not it completed, the coordinator asks each owner whose inventory it read to
release that domain's sections with `backup_release_captured_sections`, a Management-class request
that waits for the owner for as long as the owner lives. A `WITHOUT PAUSE` capture sends it to every
owner it asked before it asks them again. A backup that ends, or that has to ask for more room,
sends it to every node it reached, and the node then gives back everything it keeps for that backup,
its promised room included. A stage that request does not reach is released by the owner's [archive
retention](./backup-and-restore-architecture.md#archive-retention) as soon as the coordinator's run
ends, as membership and the interconnect decide, or at the instant the full `COMMAND_RETRY_VALIDITY`
has passed since staging, after which no retry of the command could fetch it. One owner's inventory
of a
domain's capture is one management reply, at most 68 KiB.
The fetch stream authenticates that process identity before its handler reads the stage. A
partitioned or cancelled fetch leaves the stage where it is, and a read under way keeps the owner's
file until it ends, even when the coordinator releases it meanwhile.
An owner streams each branch lifecycle and Kafka offset section from the cut's database snapshot
into its staged file under a Data conversion charge and the staged writer's output
buffer of one configured bulk chunk, covered by the capture's Data admission, so the
inventory declares a section's exact length and digest without the owner holding the section
whole. It also checks a WASM save's scheduled generation before opening that save, then streams
its raw bytes from the same snapshot into a staged section. The capture admits two 64 KiB buffers
beside the staged writer's output buffer and any room the database read needs. A save newer than
the stored checkpoint is streamed from the memory that already holds it. The save that is read supplies the descriptor's
revision. An interruption fails the capture before its inventory is published, and the
coordinator can retry with a new cut. Materialized inventories distinguish archive descriptors,
scalar identity groups and Arrow column groups. Their bounded sections are staged from a fresh
assignment-qualified capture and fetched through the same authenticated stream; the capture never
transfers an entire container as one bulk response allocation. The leader verifies each length and
digest before assembly.
A backup section opening waits for stream capacity on the coordinator and owner for as long as
the owner is live. The owner keeps the staged section available until the request is admitted.
Membership departure ends a pending opening.
Completed backup and materialized-state response streams release their request admission and
connection-stream permits before local file verification or Arrow decoding. Staging writes use
the already admitted chunks. A materialized decoder admits an encoded section and its decoding
scratch together, and a short working share is returned before waiting for a larger one.

The coordinator streams native lifecycle and Kafka metadata into quota-owned files before
installation. It admits the verified description and the conversion's working room together in
Data. Buffered file I/O uses that room. Complete encoded records stay on disk during installation.
Native checkpoints and guest saves share the file source and bounded chunk path. See [Restore
Intake And Preparation](./backup-and-restore-architecture.md#restore-intake-and-preparation) for
preparation admission and [Backup And Restore](./backup-and-restore.md#limits) for its limits.

Restore state installation uses the snapshot bulk subquota after the stopped-domain schedule is
published. The leader admits a replicated installation authority carrying its identity and term,
the restore execution, mutation lease revision and installation generation. Every request carries
that authority. A receiver waits for its generation to apply and authenticates the sending leader.
A begin request declares placement, length and digest, and the receiver checks the length against
its restore staging allowance before it takes a byte. Chunks are ordered and at most 64 KiB, and the
receiver writes each one into an invisible installation namespace of its state store as it arrives.
Finish checks the length and digest of what was written and records the checkpoint as staged. So a
receiver holds one chunk at a time and takes no room in its staging area. A domain has at most one
transfer in progress on a node: a newer begin ends the one before it. The end of the coordinator's
run ends a transfer too, and the store then reclaims its chunks.
Materialized restoration first converts archive-owned identities and exact-schema Arrow sections
to a native sealed container, whole or in pieces. The container uses these same begin/chunk/finish
requests, preserving its revision and branch generation.
For a stopped domain, owner capture selects materialized checkpoint readers from the same database
snapshot as the other captured state. Each reader retains its selected namespace and chunks until
bounded identity conversion and raw Arrow staging finish. Running and paused domains use fresh generation
capture under their assignment barriers. The capture inventory carries both through the existing
materialized section kinds and the captured-section fetch. Stored capture never activates the domain.

After all checkpoints are staged, the leader sends each target node a publish request with the
complete checkpoint and byte counts. The receiver reserves a fixed 2 MiB, validates receipts,
headers and chunk digests one checkpoint at a time, synchronizes the generation data, and commits
and synchronizes one active-generation pointer. It then deletes obsolete keys in bounded batches.
The inventory size and total payload bytes do not determine the publication reservation.
An empty inventory clears unassigned nodes and implements configuration-only restoration. Local
and remote mutations revalidate the exact authority under the applied-state read guard, held
through the storage mutation and clearing of runtime handles. Publication of a new authority or
release of the replicated start gate requires the corresponding write guard, so a delayed
coordinator cannot mutate after its successor completes installation. The store also retains the
published authority and inventory to reject lower or competing generations. An exact retry must
carry the same counts and repeats durability and cleanup before acknowledging completion.
A failure after pointer commit can leave that complete generation selected with the start gate
closed; it cannot authorize START or clear handles before durable completion.
The domain's replicated start gate is released only after all nodes acknowledge publication.
`RESUME` activates its archived lifecycle in that same completion effect; delayed coordinators
are refused once the domain is running. The transfer authority remains independent of the
archived domain start generation and the relay checkpoint revision.
The seeded transport checks stream six 6 MiB sections in bounded chunks through capture fetch and
ordered state installation after link repair. A second check restarts
the receiving process after the first 64 KiB install chunk: its replacement refuses an incomplete
finish and publishes only after a complete new 36 MiB transfer. The handlers retain counts and
digests; these checks qualify the authenticated transport, while the public restore scenarios
and storage checks qualify native containers, atomic publication and activation.
Their 300-second simulated completion deadline follows two intentional request deadlines and
allows the fixture's 64 KiB fetch and install chunks to traverse a seeded link at its 100 ms
maximum latency. The enclosing 320-second simulated horizon, 400,000-step cap and 90-second wall cap
still fail a transfer that does not complete.

The registered `backup-capture-wire` property checks complete capture, inventory and fetch messages,
and the cut's drain questions and answers as drain exchange frames, through the production payload
codec under each declared class limit. It covers every step of the cut's drain, its readings and
answers with all ten counters at zero, their full-width maximum and independent generated values,
all fourteen inventory section kinds, ordered and empty inventories, arbitrary digests, bounded
Unicode paths, and capture, drain and inventory success and refusal answers. The fetch response
remains an opaque byte stream. `backup-capture-wire-malformed` separately
checks typed refusal or complete stable re-encoding of damaged and arbitrary message bytes, and
release of management and bulk reservations. `restore-installation-wire` covers every installation
action and response, with all ten runtime state kinds parametrized and unparametrized. The server's
`backup-section-mapping` property checks the total, injective content mapping and distinct validated
archive paths. These properties supply wire and mapping evidence; the transport simulations and
public scenarios retain the authentication, fencing and recovery evidence described above. See
[Property Testing And Fuzzing](./property-testing-and-fuzzing.md) for their domains and commands.

A restore's installation requests use the bulk transport's `snapshot` joint-stream lane. Backup
capture fetches, runtime checkpoint fetches, and resource archive fetches use the `transfer` stream
slots. Restore installations and small snapshot descriptions can proceed while those streams are
busy. Each receive window is backed against the node's total before the request leaves, and a state
copy can use the Transfer Extra even while Data is full. A completed fetch releases its stream before the coordinator
verifies and stages what it received, and every installation action is one request on the `snapshot`
lane.
Staging and publication run on the blocking runtime. Authority is checked inside
the storage job after admission, so waiting for a worker cannot preserve an expired installation
right. Durable synchronization does not run on the async reactor.

A runtime-state placement names exactly the state it addresses: the domain, entity, execution unit,
state kind, and
branch; for every kind of state except branch-aggregated metrics and Kafka domain offsets,
the fingerprint of the schemas the state is laid out by; and for WASM processor guest state the
generation the committed schedule names for that branch. Branch-aggregated metrics and Kafka domain
offsets depend on no schema, so their placements carry no fingerprint and stay current across every
schema change of their entity. A backup archive separately records the Kafka ingestor's schema
fingerprint and checks it against the restore target before installing offsets. A checkpoint carries
no identity of its own: a synchronization reply,
a handoff checkpoint, and a forced-recovery preparation each carry it beside the placement that
names it. A node answers a synchronization request, and acts on a checkpoint announcement or a
handoff checkpoint, only while the placement is current on that node, so an owner never serves, and
a replica never installs, state written under a replaced schema fingerprint or guest state of a
generation that has been replaced. A node that has not applied a schedule naming the entity has no
fingerprint to place its schema-bound state under, and refuses to place it rather than address the
state under an assumed identity. A replication acknowledgement counts only toward the placement it
names, so an acknowledgement for a replaced generation never satisfies the replica quorum of the
current one.
Checkpoint descriptions, replication requests and acknowledgements carry that unit in their typed
placement envelope. Ownership-handoff and forced-recovery requests carry the unit separately as
part of their transition identity; a destination may prepare and activate one unit without
replacing a sibling unit's checkpoints.
Every step of a planned handoff (capture, preparation, confirmation and activation) is a step of a
recorded move. It names the move's identity, the leadership that runs it, its leader and its term,
and the revision whose application recorded the move. The transport refuses a step whose leader is
not the node that authenticated the connection, with `MoveStepLeaderMismatch`, before the handler
sees it. A node answers a step only once it applied that revision and while its applied record holds
the move for the step's entity, and refuses a step from a leadership it knows to be over. The gate
requests of a planned handoff, its engagement, drain status and release, name the same step as the
operation their hold is kept for, while every other entity gate names its coordinator's coordination
identity. The move replaces the schedule fingerprints a planned handoff carried: what its copy was
planned against is fenced by the reads of the move's begin and switch, so a copy prepared against
another schedule never activates, because its move never switches. An activation step answers
`CopyMissing` from a destination that applied the move's switch while it holds no copy of the unit,
and the move's executor then records an explicit reset of the unit's state.
A forced recovery of one unit is still bound to two fingerprints of the unit's ownership. The base
fingerprint is scoped to the failing-over unit itself: its node definition with its schema
fingerprint, its resolved parametrization (including an observed inherited partition count), its own
parametrizer's partition epoch and node partition transition, and its committed placement, move
history (`OwnershipTransition`) and guest-state generations — without covering unrelated graph
nodes, placement groups or parametrizers. A destination or live source replica that lags behind an
unrelated graph change can therefore still prepare the failover without stalling, while any change
to the failing-over unit's own definition, replica set, move history, parametrization or partition
transition still fails validation and retries. The target fingerprint covers what the unit's node is
declared as with its schema fingerprint, and the unit's placement and generations as the recovery
commits them, so a preparation staged against an earlier schema or generation cannot activate after
a later one is committed, and a committed change of another unit or of another node's definition
leaves it valid. So does a [topology the leader
observes](partitioned-branches.md#topology-changes-and-state) after the recovery committed, whether
the destination installs it after the recovery or together with it. An ingestor's units hand over
one state, so each carries the fingerprints of all of them. Nodes that exchange a preparation compute
the same fingerprints, so what a fingerprint covers is part of the wire contract. The control plane
computes the fingerprints of the committed Models before runtime installation and carries them in the
complete typed execution revision used for activation and reconciliation; a node does not
reconstruct them from a second schedule view.
Before forced-recovery checkpoint selection, the destination waits for its local execution schedule
to finish installing within the recovery's budget. It still validates the request's unit-scoped
forced-recovery base fingerprint and unit against that installed revision. A startup installation wait does not
classify the replica's checkpoints as absent; expiry is an installation deadline failure carrying
the domain and entity. The required request carries the coordinator's captured
`ownership-forced-recovery-budget`; the destination validates it and uses that budget while waiting for
installation and for the checkpoints of the other live nodes the unit is assigned to, without
requiring its local policy to be ready first. The coordinator sends the preparation with that
budget as its operation ceiling and bounds the entire preparation by the same captured deadline.
Every expiry of the budget, on either side, is the typed `BudgetPassed` rejection rather than a
failed preparation: the coordinator publishes nothing, every replica keeps its checkpoints, and the
next scheduling pass prepares the recovery again. The process-incarnation fence and response
envelope retain their existing ownership.

A live source that cannot describe its copy, or whose described copy was replaced, makes the next
attempt ask again: it may hold the only current state. A failed request to the destination or an
unknown destination incarnation has the same retry outcome. A copy proven damaged by its stream
length or digest is skipped so another replica can supply an intact copy; if none does, recovery
records an invalid checkpoint. A source whose membership has dropped is skipped without an answer.
A rejected earlier preparation round retries rather than reporting a missing checkpoint. A local
copy replaced after its description also makes the destination select again, rather than treating
that stale description as an invalid checkpoint. An interrupted transfer is retryable because a
connection error does not prove its source copy is damaged. If the destination cannot durably
stage its selection, it also retries instead of reporting the saved state as missing.

WASM handoff and forced-recovery preparation on a passive revision validate and retain the complete
checkpoint inventory without running guest callbacks or reading the stopped domain clock. The
guest validates its saved bytes when `START` installs the active revision, so stopped time is not
classified as missing checkpoint state.
Window state also binds to its current window model. A model replacement with unchanged schemas
therefore addresses a different checkpoint and cannot install rows accumulated under the preceding
window definition.

The same rule fences a coordinated reset. Once its `Publishing` schedule is committed, every
runtime-state request for the replaced WASM generation is stale, also while the new generation has
no copy outside its owner's memory. Replicas that were offline install the committed schedule
before accepting state, then synchronize only the new placement. A reset does not delete old bytes
through an unbounded cluster sweep; generation-addressed reads make them unreachable immediately,
and the existing bounded state-store retention removes them locally.

The leader forwards coordinated reset requests with a typed reason, so a guest request and
rejected-snapshot recovery keep their provenance across nodes.
[WASM State Page Operation](#wasm-state-page-operation) serves
`SHOW WASM PROCESSOR ... STATE <table>` across units, and [WASM Processor Description
Operation](#wasm-processor-description-operation) counts them. Neither makes a save, has one
offered or written, or takes ownership.

A replica acknowledges a checkpoint of what a processor keeps for its branches, of the branch
lifecycle that names the branches, of a relay's materialized rows and of a graph node's metric
totals only after it has written the checkpoint to its own stable storage and synchronized it, never
on receipt. A replica that already holds the announced revision of that state, or a newer one,
synchronizes and acknowledges what it holds again. An acknowledgement that ended because the owner
left sets out again once the owner is back, so the owner learns of the copy without another
announcement. A node without stable storage acknowledges nothing. No processor waits for these
acknowledgements before it answers a source or takes its next input: a replica that is unreachable,
lagging, or failing to install only keeps an older copy until it takes the newest one. The owner
announces the branch of an unparametrized processor to its replicas as soon as it appears, and, at
most once every `--runtime-state-publication-interval`, the new branches of every other processor
whose branches publish state and the branches a parametrizer partition creates, storing each
lifecycle before it offers it. A processor unit that restores its branches announces the lifecycle
it restored the same way, at once unless it may have given keys away ([Naming a new branch to its
replicas](./data-plane-concurrency.md#naming-a-new-branch-to-its-replicas)).

Before a forced takeover reads its first copy, its coordinator closes the confirmation gate on the
destination and on every other assigned replica that is still running. A departed replica cannot
block recovery when another running replica has the copy. A replica may still hold state even when it
cannot take new work, so the destination need not be a replica itself. Each gate waits for
acknowledgements already being sent to finish. The replicas keep storing newly received copies,
but hold confirmations to the former owner across the entire unit. A rejected publication sends
the exact discard to every participant; each then confirms its newest durable revision. If a
publication's answer is uncertain, the coordinator commits a barrier, checks which exact moves
reached the schedule, and discards only unpublished attempts. An error during preparation keeps
the holds until that discard or a committed schedule installs. Installation
fences late acknowledgements to the former owner for that checkpoint history; a later assignment to
the same node in a new history is unaffected. The holds keep the branch list and the state it names
consistent with what the former owner believes its replicas have saved.
Each participant saves its hold before answering the coordinator and restores it before replica
tasks start after a process restart. A participant checks the original schedule and saves its hold
under the same local installation lock, so an installation cannot finish between that check and
the durable write. The destination uses the same lock when it stages its selected copies.
Discarding the attempt and installing the resulting schedule
durably remove that hold. After a new leader commits its reconciliation barrier, participants
inspect both active and saved holds, discard unpublished ones left by former leaders, and reject
their delayed preparation requests;
a hold for an exact committed move stays until its schedule installs.

Every catch-up round of a replica synchronizes the
owner's branch lifecycle before it installs any branch checkpoint, and the replica refuses a
checkpoint of a branch that lifecycle does not name, as for a branch the owner has evicted.
[WASM State And Recovery](./wasm-state.md#copies) describes how a guest's saves reach the replicas.

A replica takes Kafka offsets into memory, acknowledges them then, and stores them on its own
snapshot schedule. [How Copies Reach The Replicas](./shutdown.md#how-copies-reach-the-replicas)
compares all kinds of state. A [`SYNC`](./domains-and-time.md#saving-a-domain-on-request) counts
none of the ordinary acknowledgements. It asks each replica for its [copy](#drain-exchange) of a
whole unit instead, and [the replica stores its
copy](./data-plane-concurrency.md#copies-a-sync-follows) before it answers. The ordinary
acknowledgements, and the commits that wait for them, are the same with and without a `SYNC`.

A replica catches the branch-keyed entities it replicates up in rounds, one replica task for each
entity, through two replication-class request kinds and, when a checkpoint advanced, a bulk stream.
A state synchronization request names one placement and the revision the replica holds of it. The
owner answers through the actual state handle published when that placement was installed: with
the revision, length and BLAKE3 digest of the newer checkpoint its state store holds, or with
nothing when the replica is current. An owner stores a revision before it describes it, so the
description never needs the checkpoint's bytes in memory: a checkpoint stored in pieces
carries its length and digest in its header, and one stored whole is at most one chunk. A unit's
branch lifecycle can be the exception. While the store already keeps a later one, which the unit
saved for its own node to [confirm a forget](./data-plane-concurrency.md#confirming-a-forget), the
owner describes and streams the one its replicas are told of from memory, where it holds that one
until the unit's next regular snapshot.

Branch-aggregate metrics retain the exact encoded bytes first selected for each dirty revision;
elapsed times are captured once. Describing, streaming and persisting that revision therefore agree
byte for byte, and restoration retains the incoming bytes until the next metric update. The replica
opens a Snapshot-subquota bulk stream for the described revision; the owner refuses a revision it no
longer holds. A stateful inferencer publishes after every batch that advanced its tensors, so the
owner of one keeps the checkpoint it described to a replica until that replica has opened it, also
when a newer one replaced it in the store ([Publication, Persistence And
Replicas](./inferencer-state.md#publication-persistence-and-replicas)). Chunks are at most the
configured bulk chunk size (64 KiB by default). The stream's bulk receive window lets the owner keep
sixteen default chunks in flight. Bandwidth, not round trips, therefore paces a large checkpoint,
and a loaded replica fetches a 40 MiB guest save in 40 window round trips rather than 640. Neither
side holds the whole checkpoint, and no size bound applies to the transfer. The owner reads the
described revision from its state store one chunk at a time, or slices a branch lifecycle it already
holds, and reserves Transfer memory for each chunk while the chunk is in flight. The replica writes
each chunk to its own store as it arrives, holding about one chunk, and waits for Transfer memory
when the node is short of it. The written chunks become the replica's checkpoint only once the last
one has arrived and the stream's declared length, received length and digest all match, in one
assignment-fenced installation that is durable before its acknowledgement; a cut or corrupted stream
leaves the previous checkpoint in place, and the unselected chunks are deleted. Only a node that
decodes a copy, to run its unit after a takeover or to project or apply it, reserves the copy's
exact size from Data, once, before it reads the copy, and holds nothing of the class while it waits.
A destination whose whole Data pool is smaller than a checkpoint it would have to decode refuses to
prepare the move, naming itself and both sizes, before anything commits. An ingestor layout handoff
captures each preceding unit once. Later projection requests carry that frozen cut's descriptors;
the source verifies their scope, revision, length and digest before describing the target slice. It
stores each projected slice once, before describing it, and serves every fetch of that slice from
its store. Receivers fetch the slice through the same bulk path.

Kafka start coordination uses a Commands request that waits for the coordinator's answer for as
long as the coordinator lives. It carries the
source's node incarnation, lifecycle generation and the ingestor's ownership fingerprint, with a
descriptor for a retained candidate. The handler binds the source node to the authenticated
connection before admitting any read, proposal or acknowledgement; runtime admission separately
checks its live membership incarnation. The current local run is checked against its installed
incarnation directly, including before membership is first published; remote runs use the
membership publication. Candidate revisions belong to the offered body. Candidate
and pending-seed bytes travel through the Snapshot bulk subquota like any checkpoint: the proposer
stores its candidate and the coordinator its pending seed before describing them, and each side
holds one chunk at a time. Instance zero selects and persists one canonical start before
answering another unit. A recipient persists and replicates its slice before acknowledging it.
Pending seed descriptions carry the coordinator's conservative native revision and explicit-start
generation. An unchanged slice remains readable across newer commits to the coordinator's own
partitions; its generation, length and digest must still match. Admission checks the current unit
layout and originating assignment before and after capture. An ended offer, changed generation,
changed body or superseded assignment fails the transfer.

Debug events name the placement, revision and declared length when streaming and after verification,
without logging checkpoint bytes. A branch checkpoint listing request names the entity's branch
lifecycle placement and the cursor the replica's previous listing
returned. The owner answers with the next changes of its catalog of the entity's branch
checkpoints, in the order they happened, bounded by the replication frame limit and each branch key's charge: each branch whose checkpoint
changed or whose replicas the owner began to wait for, with the state that checkpoint belongs to,
its newest revision and whether the owner waits for it now, and each branch whose
state went away, followed by the cursor after them and whether more changes follow. The listing
restarts from the catalog's beginning when the replica has no cursor, when its cursor belongs to
another catalog, such as one a replaced or restarted owner kept, and when it is older than the
oldest removal the catalog kept. An owner that holds no branch state of the entity answers that it
holds none. Both requests are answered only while the answering node is assigned the placement. Admission
reads the retained unit assignment from the immutable routing publication; state and catalog
selection never reads the execution, identity or replicated-state registries. Route withdrawal
ends the exact state handle before replacement, while an already admitted request may finish on
the state it borrowed. A
round synchronizes the lifecycle, reads the catalog's changes, and requests only the checkpoints of
the branches that changed or were announced, so a round in which no branch changed sends two
requests however many branches the entity has. A replica requests no checkpoint of a state its own
schedule does not name. The new state of a reset can be listed before the replica's node has
installed that reset, and is requested in the round that the replica's next schedule starts
([Replica catch-up](./data-plane-concurrency.md#replica-catch-up)).

Checkpoint descriptions and catalog listings wait for their owner, admission, connection capacity,
the answer and decoding included, for as long as the owner and its connection live: an owner that
reads, admits and hashes a large state before it answers costs the replica latency, never the
round. A selected checkpoint's bulk stream waits for its chunks the same way. A replica's request
that fails on the way is sent again at once when a new connection to the owner exists, with no
timer while none does, and after the shared back-off while the connection that carried the failure
stays; a failure no later send avoids ends it. A request whose owner leaves the live set is sent
again once membership lists the owner as live again: an owner that offered nothing meanwhile offers
nothing when it returns, so nothing else would have the replica ask again. The stop of the replica's
task ends that wait, and an assignment that names another owner cancels the task. A
branch-aggregated replica uses the same checkpoint operation, and fetches a checkpoint the owner's
offer describes whole without describing it first. Replica request diagnostics retain
the typed transport cause beneath the target and placement context, so a departed owner can be
distinguished from capacity, connection and framing failures without inspecting checkpoint bytes.

The owner of a placement offers its newest checkpoint independently to each replica the committed
schedule assigns that takes its offers and lacks the revision, using one announcer task per
replica so an unreachable replica never stalls offers to healthy replicas. At most one offer of a
state is on its way to a given replica at a time. The dispatcher sends the offer until it is
delivered or the replica leaves; nothing offers it again on a timer and no send carries a timeout.
When an offer ends because membership dropped the replica (`TargetLeft`), the same per-replica
task waits once for membership to list the replica as live again — coalescing any newer copies the
replica missed while away — and ends immediately if the schedule stops naming the replica, a later
owner history begins, or the state goes away. Once the replica is live again and still assigned,
that task offers the newest checkpoint. An owner that installs a schedule offers its newest
checkpoint once more to each replica the schedule names and the one before did not, because such a
replica may have missed the schedule in between and asks for nothing.

A replica that cannot take an offer answers `StateReplicaReadiness` saying it is not ready, and the
owner offers it nothing more until a newer `StateReplicaReadiness` of that replica says it is ready,
which has the owner offer it its newest checkpoint. The dispatcher sends an answer until the owner
takes it or membership drops the owner. An owner that was dropped still needs it, because it would
offer nothing for good. So the replica sends its newest answer again once membership lists the owner
as live. Membership wakes that wait, and no timer runs.

Each answer carries the incarnation of the replica's run and a number the run raises with every
answer. Within a run the higher number is the newer answer, so one that arrives late or twice
changes nothing. Between two runs the order of arrival decides. All answers travel in the
replication class, which has one connection per peer, and the next run of a peer binds that
connection's slot only once the peer's earlier connections in it have closed and their streams have
ended. So everything one run said arrives before the first answer of the next one. The incarnation
only tells the runs apart. It is the clock of the node's start, so a later run can have a lower one.

A refusal counts only while the member list names the run that made it, and it is forgotten when the
list begins to name another run of that node. A replica keeps what it refused in memory only, so its
next run would never take it back. [Whether a replica takes
offers](./data-plane-concurrency.md#whether-a-replica-takes-offers) owns this protocol.

Each replica's announcer ends once that replica holds or has been offered the newest revision,
refuses offers, leaves the schedule, the node stops being the placement's primary, a later owner
history begins, the placement's state goes away, or the node stops. A newer checkpoint taken
meanwhile raises the revision on offer instead of starting a second announcer for the same
replica, and starts announcers only for ready lagging replicas that do not already have one
running. Each announcer retains the installed route
and reads its primary and replica set from the same assignment slot used by checkpoint execution.
Removal, a replaced identity or loss of primary ownership ends its next step (and cancels an
in-progress return wait immediately via the assignment watch). Terminal runtime
teardown cancels a pending announcement dispatch after domain drain, then joins the announcers
before withdrawing their routes; a replica whose offer a stopping owner cancelled synchronizes with
the placement's next owner when its replica task starts. The owner records
the highest revision each
replica acknowledged, so an acknowledgement delivered after a newer one never lowers it, and a
Kafka offset commit waiting for its replica quorum completes on the acknowledgement that satisfies
it and has no deadline of its own: a replica that is slow while it lives costs the commit latency,
never failure. Only a node that holds a placement's state announces it: an ownership handoff
announces the final checkpoints it captured from live state, and the placements it fills from its
storage or with an empty checkpoint reach replicas through their own synchronization. A replica acts
on an announcement by waking the task that keeps its copy of that placement current, which keeps the
announcement until it next waits when it is busy; an announcement of a placement the replica holds
no state for wakes nothing. The announcements of a branch-keyed entity's lifecycle and branch
checkpoints wake the entity's one replica task, which takes the newest announcement of each at the
start of its next round and fetches or acknowledges each announced revision then. The owner also
offers `BranchCheckpointsChanged`, the revision of the lifecycle it tells its replicas of and how
far its catalog of the entity's branch checkpoints reached, to each replica that takes the entity's
offers, at most once every `--runtime-state-publication-interval` while the entity's branches
change, it begins to wait for its replicas to have one, or it saves a lifecycle that they have to
confirm before [a moved key's claim is
settled](./data-plane-concurrency.md#confirming-a-forget), keeping at most one in-flight offer and
at most one return-wait per `(entity, replica)` so repeated publications coalesce onto the newest
offer and end when the replica leaves the schedule or the lifecycle ends; a round it alone starts
asks for the lifecycle or reads the catalog only when the replica
lacks what the offer names. The branch states of an entity share the readiness of its lifecycle
placement.

A replica tells the owner which copy it holds in a `StateReplicationAck`, for every kind of state
through `Runtime::acknowledge_replica_copy`. It sends one for a copy it has just stored, for one
that is offered to it although it has it, and for one that [the owner may not know
of](./data-plane-concurrency.md#what-a-replica-already-holds), as when a unit waits until its
replicas have a key it took over. The dispatcher sends it until the owner takes it or
membership drops the owner. An owner that was dropped still needs it: the owner offers a revision
once, and a Kafka offset commit or the forget of a claimed key can wait for this very answer before
the owner has a newer revision to
offer. So the replica acknowledges again once membership lists the owner as live, and names the
newest revision it holds then instead of the one the owner missed. Membership wakes that wait, and no
timer runs. It ends when the replica's task is told to stop or ends, as it does when the schedule
gives the state another owner. An acknowledgement that arrives twice or late changes nothing, because
the owner keeps the highest revision each replica reported.

The owner publishes an empty final window checkpoint when it evicts a window branch, unless a later
lifetime of the key published the checkpoint ([The lifetimes of a branch
key](./data-plane-concurrency.md#the-lifetimes-of-a-branch-key)). A replica that installs that
revision replaces the evicted branch's rows and sketch panes with the empty state. The branch lifecycle checkpoint records an incarnation for each branch;
restoring a window checkpoint with a different incarnation starts an empty window. Reusing a branch
key after eviction therefore cannot attach a prior lifetime's retained rows, even when the earlier
checkpoint remains on a replica.
Window checkpoints carry a sealed container with separate bounded Arrow sections for retained
input and aggregate arguments, plus bounded typed sections for delayed histogram removals. Its
header also records the copy kind, final or running with the domain time it was published at, so a
branch that a promoted replica or a moved partition reopens from a running copy reports the rows
it lost ([Window Acknowledgements And
Recovery](./processors.md#window-acknowledgements-and-recovery)). Its
revision, row count, and branch incarnation are checked across the sections before restoration;
the ownership handoff and replica installation fences still govern whether the checkpoint can be
installed. A section that exceeds its snapshot-section limit or disagrees with the container fails
to open. Sealing stages one bounded group at a time. It waits for its working memory and refuses
an individual reservation that can never fit.

Materialized relay snapshots are sealed one bounded identity/Arrow group at a time. When the node's
[staging area](./backup-and-restore-architecture.md#staging-room) has room for the whole container
now, the container goes to a file there. Otherwise a save writes it straight into the state store,
and the node keeps the rows it was sealed from until the relay saves newer ones. A description holds
the container's exact length, digest and revision, never its bytes. A fetch response reads the file
while the node keeps one and otherwise seals the kept rows again, which gives the same bytes, and it
releases each bounded chunk before the next. Local periodic persistence writes the same container as
64 KiB segments, synchronizes data before replacing the header, and retains the namespace selected
before executor admission. An ownership handoff saves the relay the same way and describes the copy
its store then holds. A replica writes the chunks it receives into its own state store. The store
selects the copy once its length and digest are those of the description, and the replica forces it
to disk before it takes the rows into memory and acknowledges them. No path requires a reservation
proportional to container length, and neither a save nor an answer to another node waits for staging
room.

Kafka offset replica catch-up first asks `describe_kafka_offsets` on the Commands pool whether
the owner's revision advanced. Its typed answer distinguishes an unchanged revision, a newer
revision, and the shared remote-operation refusal classes. An unchanged checkpoint is neither
encoded nor transferred. A newer checkpoint uses `sync_kafka_offsets` on Bulk with the Snapshot
subquota, and waits for its chunks for as long as the owner and its connection live.
Its native checkpoint retains the optional applied-start generation beside every offset and topic
schedule, so promotion does not reapply an explicit start.
The owner retains the admitted offset topology and reads its conservative revision before the
offset slots. It encodes a staged file when the area has room now. With full staging, it captures
the offset positions once and encodes them directly into the state store's chunks. Each path uses
Quiesce for local encoding and Transfer for bounded file reads and delivery. It sends a 48-byte
header with the revision's lineage and number and the digest, followed by the payload. The
declared response length covers the whole native checkpoint. The receiver takes staging room for the declared length before it reads the
payload. Without room now, it gives the stream back, waits for the room while it holds no stream,
and asks again. It stages bounded chunks, releases the response stream at EOF, verifies exact length
and digest, and decodes current archived entries directly into a new table under admitted CPU work.
Cancellation is checked between file blocks and native entries. Only complete conversion
reaches the replica's assignment-token installation barrier; a promoted or replaced assignment
rejects a delayed transfer. The replica acknowledges its installed revision afterward. A Kafka
commit or reset waits for that acknowledgement without a deadline of its own, so a replica that
needs long for a large checkpoint costs the commit latency, never failure. A replica acknowledges to
no node the schedule took the unit from, so that node gives up the commit it still waits for [when
it stops the unit](shutdown.md#when-the-former-owner-is-gone). Transfer and admission failures
preserve their typed causes in the replica diagnostic and retry on a later round.
A round that finds the checkpoint unchanged acknowledges the held revision again without another
transfer, and so does an acknowledgement that sets out again once the owner is back.
The replica checks its installation assignment before reporting that revision; promotion or
replacement fences a retained task's acknowledgement as well as its delayed installation.
Debug checkpoint events identify encoding, receive and installation boundaries by placement and
revision, with declared byte length once known. Their timestamps distinguish encoding, transfer
and conversion delays without logging checkpoint payloads or partition offsets.

Ownership handoff capture returns the same checkpoint descriptions as a bounded control response.
The destination fetches each exact revision from the source over the Snapshot bulk subquota before
validating its state and publishing the prepared handoff. A failed, truncated, superseded or
digest-mismatched fetch fails preparation without installing a partial checkpoint. The source
serves a handoff fetch from the exact checkpoint capture persisted in its state store. An ordinary
replica fetch selects the published state handle. Capture stores the newest save of each guest
branch and describes it before it turns to the next branch, so it writes one save at a time and its
control inventory holds descriptors, never a save's bytes. Other state kinds complete
their existing persistence steps before description. No checkpoint body enters a
replication-class message. Preparation retains its verified checkpoint set until activation, so
the destination's total held bytes still grow with the number and size of the entity's branches.

The forced-recovery prepare and discard requests use the Replication class. Both carry the
leader's term and a coordination identity bound to the authenticated peer process. A discard
also names the exact preparation, including its destination incarnation and the fingerprint of the
unit's target ownership. The destination checks the declared term against its observed leadership
and holds a discard from a leadership it has not observed yet until it has observed it or a later
one. An accepted discard fences delayed prepares from that round before it removes the named staged
state. See [Planned Ownership Handoffs And Failover](control-plane.md#planned-ownership-handoffs-and-failover)
for the publication and rejection rules.

Runtime-state synchronization replies and materialized-snapshot descriptions carry the shared
typed remote-operation failure envelope. Rejection, absence, temporary unreadiness, and execution
failure remain distinct across the node boundary, and the requester keeps that classification in
its local replication or snapshot-exchange error. Only an execution failure includes the serving
node's opaque diagnostic text. A materialized snapshot is streamed only after a successful typed
description identifies its exact length, digest, revision, fence, and branch generation; the
placement that the request names supplies its schema fingerprint.

Sealing a newer materialized generation may replace a description before its bulk fetch opens.
The producer then returns a typed precondition refusal (HTTP 412). The requester re-describes and
opens the replacement, again each time the producer replaces it, and each step waits for as long as
the owner lives. This is
neither an absent dependency nor a general execution failure: `REQUIRED WAIT`, `REQUIRED SKIP`
and defaults still apply to the state actually read. Other refusals and transport, length, digest
or decoding failures remain errors. An opened stream retains the exact file or rows it answers from;
the owner retains no history on behalf of descriptions that may never be fetched. Successful reads
add no round trip, timer, clock read or retained allocation. The current wire fingerprint fences
this typed refusal together with the rest of the interconnect contract.

Runtime-state message properties use the production bounded encoder and decoder for each
request's command, replication or bulk transport. The `runtime-state-replication-wire` target checks
complete request and response values, including every state kind, schema and WASM generation,
model kind, checkpoint read kind, ordered listing, full-width counters, checkpoint length and
digest, forced-recovery round identity, and each remote-operation refusal and subject. Branch floats are compared by their bits,
including signed zero and nested collection values. `runtime-checkpoint-listing-owner` additionally
checks the complete runtime owner listing across its semantic conversion and the replication
response codec. Its current branch-key domain is nonempty, has distinct canonical field names,
valid datetime text and finite floats; datetime spelling is canonicalized by the runtime owner.
The separate `runtime-state-replication-malformed` and `runtime-checkpoint-listing-malformed`
targets exercise bounded damaged frames, encoding limits and typed invalid-branch refusals in
removed and revised entries. Each property checks that no codec reservation survives its case.
These are message and conversion checks; transport framing, scheduling and recovery retain their
separate simulation and public-scenario evidence. Run each named target with `just test-bolero
<target>` for randomized/corpus checks and `just fuzz <target> <seconds>` for an actual sanitizer
campaign through the same assertion.

`RkyvMessage`, the public supertrait and response bound of the typed request contracts, is
nameable at the interconnect crate boundary. Its existing encode/decode methods use the owning
executor, pool class and byte limit; semantic conversion callers use that same codec rather than
recreating serialization or validation outside the engine. This introduces no separate codec,
message shape or execution mode.

Domain routing retains each materialized relay unit's installed-state publication from the shared
state-replication routing owner. A branch dependency resolves only its own partition's owner, and
each generator unit enumerates only its source unit's rows. They use that unit's immutable index,
while the selected route validates its retained assignment identity. Retirement ends the exact state
intake before removing its member; an ending predecessor cannot withdraw its replacement.
Materialized installation refuses an earlier owner history, and within the same history a lower
revision or branch generation, before changing live rows. Transport decoding and the snapshot
container remain owned by their existing engines; this publication introduces no wire or
stored-container variant.

A materialized dependency reader looks whether a hold keeps reads of its selected unit's state back
before it reads local state or requests remote state; a hold of a sibling unit leaves its read
available. [Dispatch-gate engagement](data-plane-concurrency.md#dispatch-gate-engagement) states
which holds keep such reads back. The reader may observe the committed destination just before that
node activates its prepared state, or the previous destination just after it leaves the assignment.
A rejected, absent, or not-ready snapshot description in this handoff window means the dependency
has no available record for that read. The dependency policy then waits, skips, or supplies its
declared default; `REQUIRED WAIT` retains the batch and wakes on routing, state, or remote-owner
progress. When a connection to a live owner breaks while describing or streaming a snapshot, the
read asks again over a replacement connection (and yields as handoff absence if an installed
routing revision moves the unit to another owner meanwhile); execution failures, departed owners,
and unrecoverable transfer errors remain errors.

Generator scans describe their selected source owner on every occurrence. They retain one
verified decoded generation and fetch bytes only when the owner, placement or complete sealed
envelope changes. The envelope's digest, length, owner history, revision and branch generation
all participate in reuse, so a restarted owner with changed contents at an equal or lower revision
requires another transfer. A failed description never authorizes serving the retained view.
After a precondition retry, the cache retains the envelope actually verified with its contents,
so a subsequent unchanged read reuses that generation without another bulk transfer.
This uses the existing describe and bounded fetch operations without another wire form or lane.

The [Control Plane](./control-plane.md) defines when replicated changes and resources become
authoritative. The [Data Plane](./data-plane.md) defines how a local execution consumes transferred
state. The interconnect supplies bounded delivery between those owners and does not reinterpret
their state.

## Client Producer Links

A client may open a producer for a [client ingestor](./ingestors.md#client-ingestors) through any
live node. When the serving node does not execute the ingestor, it forwards the producer to the node
that does over one `client_producer_link`: an ordered duplex stream on the relay pool, admitted
through the shared relay subquota, with the transport connection-setup deadline, five seconds by default. A serving node keeps at most
one link to each owning node, opened by the first producer that needs it and shared by every
producer it forwards there, so forwarding holds one stream per peer however many producers use it.
Two opens racing for one owner start one link.

The opening frame names the serving node, its receive-frame bound and its sender heartbeat. The owner first returns
`LinkOpened` with its own heartbeat, before any producer answer or idle event. It refuses a link whose named node is
not the peer it authenticated. Each forwarded producer then has a key the serving node assigns and
never reuses within its process, so a late frame about an ended producer can never reach a later
one. The serving node sends `Open` with the session's authenticated typed user name, the domain,
ingestor, expected fields, credit, and the largest batch one submission may carry, then the
producer's `Submit` frames carrying the Arrow IPC
bytes of each batch and its `Clear` frames, and finally `Close` or `Detach`. The owning node answers
with `Opened` and the producer's description or `Refused` with its refusal, then the producer's
`Admitting`, `Outcome`, `Rows` and `Admission` frames, and finally `Ended` with a reason or `Closed`. The
serving node checked the committed domain, schedule and ingestor before it forwarded the open, so
an owning node that runs no endpoint of the ingestor yet, as one that has not installed its domains
again since it started, refuses it as `EndpointUnavailable` rather than classifying the endpoint
from its own installation.

The owner retains each producer's user identity separately and supplies it as `metadata.user` on
that producer's batch rows. The authenticated serving node supplies the identity at open; it does
not come from submitted Arrow fields or the link's peer name.

Frames of one producer keep their order in both directions, so its open precedes its batches and
its outcomes, admission changes, and end follow the answer to its open. A batch travels at most once
over the link, and the frames are validated and reserved in the node's total as transfer work like
every other relay-pool operation.

For an admitted batch with noncompleted rows, each `Rows` frame carries the producer and submission
identities, the submitted row count, total entry count, and the offset of this part. Its ordered
entries carry the original zero-based row index and the result code. Both nodes use the same
bounded message for each failure code. The owning node sizes each part within its outbound relay
encoded limit and the serving node's advertised receive bound. The first row fits inline in the
frame envelope. The serving node keeps the cleared batch outstanding until the complete ordered
table arrives. If the link is lost partway through the table, the batch's outcome is unknown.

Every frame stays within what both nodes carry. The serving node encodes it within its own relay
encoded limit (`--execution-relay-encoded-bytes`), and the owning node accepts it within its
committed relay batch bound (`--interconnect-relay-batch-bytes`), the receive bound of its
capability record. A frame above either would end the link and every producer on it, so the
largest batch a forwarded producer may submit never exceeds either bound less the envelope of a
`Submit` frame, which the frame's archived layout fixes:

- The serving node asks in `Open` for the largest batch its session's frame admits, or what its
  own relay encoded limit carries if that is less.
- The owning node grants at most what its committed relay batch bound carries, and never more
  than the producer's window.
- The serving node answers a batch above the grant at once as `NotAdmitted` with
  `InvalidBatch(TooLarge)`, the answer the owning node gives a batch above a grant it receives,
  and never forwards it. The producer stays open, and so does the link.

Neither bound is ever too small for one batch. A node whose relay encoded limit or committed
relay batch bound cannot carry a `Submit` frame's envelope and one byte of batch beside it, or a
consumer stream's `DeliveryChunk` envelope and one byte, refuses to start
([The Startup Preflight](node-settings.md#the-startup-preflight)). A link between two running
nodes therefore carries at least one byte of batch, and no forwarded producer or consumer is
refused for its nodes' bounds.

A producer on the node that executes its ingestor crosses no link, so neither bound limits its
batches: its session's frame and its window do, and decoding holds a batch to the node's relay
decoded limit.

Two registered properties hold the link's frames to the stream's codec.
`client-producer-link-frames` generates the opening message, every frame of the serving node and
every answer of the owning node, and requires each to reach the other end with every field it was
sent with. `client-producer-link-frames-malformed` damages those encodings, reads a frame as
another direction's type and reads arbitrary bytes, and requires the codec's typed decode failure
or a frame the codec keeps whole. Neither leaves anything reserved in the node's total.

The owning node queues a forwarded batch like any other, but admits it only once the serving node
has cleared it. When the batch's turn in the ingestor's window comes, the owning node takes a slot
of the window for it and sends `Admitting` naming the batch. The serving node records that the
batch may now be admitted, answers `Clear`, and from then on counts the batch as possibly admitted;
only on that `Clear` does the owning node hand the batch to its admission worker. The serving node
clears only a batch it forwarded and holds no outcome for, and it answers in the order it was asked,
so clearances return in the order the owning node requested them. Admitting a forwarded batch
therefore costs one more round trip of the link. A batch awaiting its clearance holds its slot of
the window, so a serving node that stops answering holds at most the slots it was asked to clear,
until the silence limit ends its link.

The serving node's producer-open capability bounds the owning node's answer, including opening
the link; its default is 20 seconds. The opening request announces the serving node's checked
heartbeat interval, and the owner's first answer announces its own. Each receiver derives its
silence limit as five times the sender's announced interval. The default interval is two seconds,
giving ten seconds of tolerated silence. Nodes with different intervals retain the same one wire
shape and use the peer's interval for receiving and their own interval for sending. Opening must
finish within its deadline, and a missing or invalid announcement ends it. The owning node skips
a heartbeat rather than queue it behind its configured answer capacity, 64 by default.
When a link ends for any reason, the serving node refuses the opens it
has not heard back about as `EndpointUnavailable` and ends every producer the link carried as
`OwnerLost`. Before that end, it answers each batch of the producer that it never cleared — whether
it sent the batch or the link ended before it could — as `NotAdmitted` with `ProducerEnded`: the
owning node admits nothing without a clearance, so none of those batches entered the graph. Only
the batches it cleared become `OutcomeUnknown` with cause `OwnerLost`. A crashed owning node closes
its connections and ends the link at once; one that stops answering without closing them ends it
when the silence limit passes. The owning node detaches the link's producers: their admitted
batches continue through the graph with nobody left to answer them, and the batches it queued or
was clearing are dropped unadmitted, releasing their slots of the window. A later producer opens a
new link.

Opening a forwarded producer reserves no memory on either node. Each batch's bytes are reserved on
both before the client may send it. When the client asks the serving node for credit, the two
nodes reserve the bytes in their own `intake` pools one after the other, the node with the lower
name first: a serving node with the lower name reserves its own and then sends `Credit` naming the
producer, the credit and its bytes; one with the higher name sends `Credit` first and reserves its
own once the owning node answered. Taking the two pools in one order everywhere means that
producers forwarded in both directions between two nodes never each hold one node's memory while
waiting for the other's. The owning node reserves its share on a task of its own, so a wait for
memory never holds up the link's other frames, and answers `CreditGranted`, or `CreditNotGranted`
when the producer is no longer attached there and nothing is held. Only once both nodes hold the
bytes does the serving node grant the client. `Submit` names the credit its batch uses; the owning
node retains the batch under that credit's reservation until the batch's outcome, and drops an unused
credit's reservation when the producer is released. The link adds no reservation of its own
beyond the transport's per-frame charge.
[Client Session Protocol](./client-session-protocol.md#producers) describes what the client sees.

## Client Consumer Streams

When a session opens a consumer of a `TO CLIENT` emitter executing on another node, the serving
node opens one `client_consumer_stream` duplex stream for that attachment on the relay pool and
shared subquota. The opening request names the authenticated serving node, domain, emitter, exact
schema fields, granted window and the largest delivery chunk the serving node takes in one frame.
The owner checks the peer identity and attaches to its local emitter endpoint before replying
`Opened` with the endpoint description or `Refused` with a typed cause. Neither node reserves
memory for the window. The owner charges each delivery as Emitting work when its emitter prepares
it, until the application settles it. The serving node sets nothing aside: it sends `Fetch` to ask
for one delivery, and asks for the next only once its client took the last one. It therefore holds
at most one delivery its client has not read, outside every pool, at most the emitter's batch
maximum, which the granted window holds. The owner sends a delivery only when asked, and every
other attempt it assigned to the consumer waits on the owner, retained by its emitter; an attempt's
`ACK TIMEOUT` runs from that assignment, as for a consumer on the owner's own node. The serving node
reserves a delivery's place in its client's queue when it asks for the delivery, so relaying never
waits for memory, and it reads the stream at all times. A serving node that stopped reading while
its client was slow would leave the answers to the client's settlements behind the next delivery,
and the stream's unread bytes would count against its connection's receive window, which four
stalled streams fill at the default stream and connection windows, holding up every other stream of
that connection.

The owner sends each attempt's identity, fresh ACK reference, source relay, opaque branch
fingerprint, member count, execution snapshot and total byte count before its Arrow IPC bytes,
which it splits into ordered chunks that the relay pool carries as transfer work in each node's
total. Every chunk frame stays within what
both nodes carry, as a producer link's frames do. A chunk is at most 1 MiB, never more than the
serving node announced, and never more than the owner's own relay encoded limit carries beside a
`DeliveryChunk` frame's envelope, which the frame's archived layout fixes. The serving node
announces 1 MiB, or less when its committed relay batch bound carries less beside that envelope.
Both bounds carry at least one byte beside that envelope, since a node whose bounds cannot refuses
to start, as [Client Producer Links](#client-producer-links) describes. The serving node checks that
a delivery was asked for and that its announced length is within the emitter's batch maximum,
refuses a chunk larger than it announced as a break of the stream contract, and reassembles one
delivery before answering a client read. It sends `Settle` frames with a stream-local correlation
key and receives one typed result for each; an independent writer keeps settlement and heartbeat
sends from blocking response reads. The opening request and the owner's first answer announce their
respective heartbeat intervals. Each receiver tolerates five of the peer's intervals without
traffic; each sender uses its own interval. The two-second default therefore tolerates ten seconds
of silence, while mixed intervals remain independent in both directions. Stream-open deadlines and
the owner-answer and serving-writer capacities are node capabilities. One captured open deadline
covers both transport setup and the first answer; silence expiry follows the peer's announced
cadence independently of the local send timer. A lost stream detaches the owner's consumer, revokes
its attempts and allows the retained batches to be reassigned. When the owner ends the consumer
itself, at the first attempt the client leaves unanswered past `ACK TIMEOUT` or when the emitter
endpoint ends, it sends `Ended` and ends the stream at once, whether or not a `Fetch` is
outstanding. However the stream ends, the serving node drops the delivery its client has not read
and answers the client's next read with the end, never with a delivery the owner took back. Output
and ACK state stay volatile,
so an owner loss can require upstream replay. [Client Session
Protocol](./client-session-protocol.md#emitter-consumers) owns what clients observe.

`client-consumer-stream-frames` and `client-consumer-stream-frames-malformed` hold the stream's
frames to its codec as the two link properties hold a link's: every opening message, serving-node
frame and owning-node answer reaches the other end whole, a chunk of the largest size included, and
damaged bytes fail with the typed decode failure or decode to a frame the codec keeps whole. They
check each frame alone. Putting a delivery's chunks back together stays with the serving node's
relay, and no property splits a delivery at arbitrary bytes; Shuttle checks hold that relay to
asking for the next delivery only once its client took the last one, whether the client keeps
reading, stops reading or the stream ends first, and to withdrawing what waits for the client once
the stream ends. `client-emitter-deliveries` holds the Arrow IPC
stream those chunks carry, from the emitter that writes it to the client library that decodes it.

## Awaited Client Endpoints

A session refuses a producer or consumer open as `EndpointUnavailable` when the node the committed
schedule places the client ingestor or client emitter on does not execute it yet, or when the link
to that node ended before it answered, and announces the refused open once that node does
([Refused Opens And Their
Announcements](./client-session-protocol.md#refused-opens-and-their-announcements)). The serving node
learns it from that node with one typed `client_endpoints_awaited` request in the management class
and its shared subquota. The request names every client endpoint, a domain and its client ingestor
or client emitter, that the serving node's refused opens wait for on that node, each once. The
executing node answers as soon as it executes one of them, at once when it already does, naming
exactly the named endpoints it executes: a client ingestor whose execution it installed, or a client
emitter whose endpoint takes consumers. It reads its own registries after it subscribes to its
announcement that a client endpoint started, so an endpoint that starts while it reads still answers
the request.

The request has no deadline of its own. It is held on its peer's live connection for as long as no
named endpoint executes, and ends, as every typed request does, with its answer, with the requester
that withdraws it, or when liveness or membership end the peer ([Liveness And
Deadlines](#liveness-and-deadlines)). The serving node sends it with `Transport::retry`, so a link
that breaks under it sends it again once a connection returns ([Sending A Request
Again](#sending-a-request-again)). Each refused open that waits on it also waits for the next
committed schedule change and for the node leaving the membership, whichever comes first; an open
refused because its link ended also waits for a connection to that node established after the open
was sent.

A serving node keeps at most one such request outstanding to each executing node, whatever the
number of its sessions and their refused opens: it occupies at most one shared management slot per
pair of nodes, and names at most the client endpoints the schedule places on the executing node.
It sends the request again when an endpoint joins or leaves the set it waits for. An endpoint the
answer names leaves the set at once and ends the waits of the opens that awaited it; the request
goes again for the endpoints that remain. A request whose retries end unanswered, because no later
send can carry it, ends every wait it served, so each refused open is announced and opened again
rather than waiting for nothing, and the request is not sent again until the set changes. The
Turmoil scenario `transport::client_endpoints::an_awaited_client_endpoint_is_answered_once_it_executes_across_a_broken_link`
holds the request across a partition that liveness closes the connection under, sends it again once
the link returns, and requires the answer to name exactly the awaited endpoint that started.

## Following Handoff Releases

A question that a planned move keeps from being decided waits until a node does something that
changes the answer. Two things a node does can, and each is a handoff release:

- **It releases the hold of a planned move** (`HoldEnded`). Only the nodes that take part in the
  move hear that its hold ended ([The Hold Of A Planned
  Move](./control-plane.md#the-hold-of-a-planned-move)), and a move that is given up changes no
  schedule either. So a node outside the move that waits for a unit the hold keeps from answering
  has to ask the node that runs it.
- **It changes its partition services** (`ServicesChanged`). Every node installs a committed move by
  itself, one earlier than the other. When one partition has to claim a key from another one, the
  claiming partition's node asks the next owner only once it has installed that owner. So whoever
  waits for the key on another node has to ask the claiming node when it did. Once the claiming
  partition left the partition count change, it needs no other partition for the key, so its node
  counts that as a change too.

Each run of a node counts each of the two, from zero on. A count advances once whoever asks again
finds the change: the released units are free, the new service is in its place, or the partitions
have left the count change. A waiting node asks for a count with one typed `handoff_releases`
request, in the management class and its shared subquota, which names the node that counts and the
release, and carries the count the waiting node holds, or none. The asked node answers with the
count as soon as that differs, so the first question is answered at once and the next one is held
until the node does it again. Whatever a run held ended with that run, so a count names its run by
the node's incarnation. The counts of two runs always differ, and a node that runs again answers at
once, whether or not either run did anything.

The node that counts need not be the one that is asked. When a partition cannot claim a key because
the owner that holds the key rests, only the claiming partition's node had to reach the node of that
owner. The waiting node may not reach it at all. So it asks the claiming partition's node about the
holds released there as well. That node follows the other one in the same way, for as long as the
question is open, and passes the count on unchanged.

A first count takes as long as the node that counts cannot be reached. So whoever waits asks for one
only when its own question has to reach that node as well, and stops waiting for it as soon as
anything it already watches changes ([Moving a parametrizer
partition](./data-plane-concurrency.md#moving-a-parametrizer-partition)). A wait therefore depends
on no connection that the next question can do without.

Because the run and the number are those of the node that released the hold, no release is missed
while the node between the two follows nobody, as between two questions or after it started again:
its next question finds a count that the waiting node does not hold. The node between always asks
the one that counts, so a count passes through one node at most. When that one left the cluster, the
node between cannot follow it and answers so, and the waits for it end.

The two have counts of their own because the node a partition leaves does both for one committed
move, first the change and then the release. Most waiters wait for the release alone, since their
own node changes its services too. Told of the other node's change as well, they would often ask
that node again before their own one knows the next owner.

A count names no unit. A waiter has an answer before it repeats its question, and it takes every
later answer as a reason to ask once more. A release that has to do with another move costs it one
such question.

The request has no deadline of its own and ends as every typed request does ([Liveness And
Deadlines](#liveness-and-deadlines)). The waiting node sends it with `Transport::retry`, so a link
that breaks under it, or a peer that does not serve it yet, has it sent again ([Sending A Request
Again](#sending-a-request-again)). A node keeps at most one such request outstanding to another node
for each count it asks that node for, whatever the number of its waiters, and withdraws it with the
last of them. So the waits of a node take two shared management slots of its connection to another
one, and one more for each further node whose count that one passes on. When the followed node
leaves the membership, every wait for it ends, and each waiter finds out from its next question who
decides now. A node reads its own counts without a request.

Two Turmoil scenarios carry the question over the member link.
`transport::handoff_releases::a_release_behind_a_broken_link_is_answered_once_the_link_returns`
releases a hold while a partition cuts the asker off, and requires the question sent again to find
it. `transport::handoff_releases::a_restarted_node_answers_at_once_though_it_released_as_many_holds`
crashes the asked node under a held question, and requires its next run to answer at once.

## Awaited Materialized Units

A message that `REQUIRED WAIT` parks for a row of a materialized relay unit another node owns waits
for that node to answer one typed `materialized_units_awaited` request, in the commands class and
its shared subquota ([Materialized relay
entries](./data-plane-concurrency.md#materialized-relay-entries)). The request names every such unit
the asking node's parked messages wait on at that node, by its domain, relay and unit, each once
with what the asking node last learned of the branches that hold a row in it: nothing yet, no state
of the unit on that node, or the state's instance there and how many changes of its branches that
node counted, both of that node's current run. The owner finds each unit's state from its own
assignment of the unit, as it stands on each pass, and answers as soon as what it holds for a named
unit differs from what the request names, at once when it differs now, naming exactly the units that
changed. It subscribes to the unit's installed states, to the branches of the state it reads and to
its own state assignment publications before it reads them, so a change while it reads still answers
the request. An owner that stops answers with no unit, and the asking node then asks its next run.

The request has no deadline of its own. It is held on the owner's live connection for as long as no
named unit changes, and ends with its answer, with the asking node that withdraws it, or when
liveness or membership end the peer. The asking node sends it with `Transport::retry`, so a link that
breaks under it sends it again once a connection returns; it asks the next run of an owner afresh,
and an owner that left again only once it returns. Losing the owner wakes no parked message: the
routing revision that names the unit's next owner does. The asking node keeps at most one such
request outstanding to each owner, whatever the number of its parked messages, so the waits occupy
at most one shared command slot per pair of nodes. It sends the request again when a unit joins or
leaves the set it waits for, and after every answer with what it learned; the waits of an answered
unit read the unit again. A unit leaves the set once its last waiting message is released or its
task stops, so a stopped waiter leaves nothing with the owner.

## Awaited Partition Holdings

A claim step whose holding unit refused it as not ready or unknown, or that found indistinguishable
copies of a key among holders, waits for what those holders publish about the partition transition
to change ([Partition transitions and key claims](./data-plane-concurrency.md#partition-transitions-and-key-claims)).
Its node learns it from the node that owns a holder with one typed `partition_holdings_awaited`
request, in the commands class and its shared subquota. The request names every holding unit the
node's claim steps wait on at that node, each once with what the node last learned of its holdings:
nothing yet, no holdings published, or the revision of the holdings published there, which every
registration and publication of a unit's holdings advances. A unit that refused a forget because a
planned move froze it publishes its holdings once more when the freeze ends, so the refused step is
taken again even when the move was cancelled and nothing else changed. The owner answers as soon as
what a named unit publishes differs from what the request names, at once when it differs now. It
goes on answering while it [saves what it holds](shutdown.md#saving-what-the-node-holds) to stop,
because the save can wait for a record that only the asking node's claim lets go on. Once all its
units have ended, it answers every question that is still open without naming a unit, so none of them
holds up the end of its connections, and the asking node then asks the owner's next run. A step waits
at the node that owned the holder when it joined.
Once a planned move gave the holder to another node and that one refuses the step as well, the step
joins the wait there. The request has the lifetime, the retries and the one-per-pair bound of
[Awaited Materialized Units](#awaited-materialized-units); a holder this node owns is waited for on
its own registry, without a request.

## Domain Clock Progress

A paced domain's mapping, generation, and authority fence are committed control-plane state. The
interconnect carries only replaceable progress from that committed authority. It uses a typed
management request in the reserved progress subquota, rather than an unclassified cluster event.
The response confirms that the authenticated receiver evaluated the report against its current
fence; it does not establish or replace the receiver's committed clock mapping.

For each domain and installed remote node, the authority owns one delivery loop with at most one
request in flight and one latest pending report. A newer logical frontier replaces the pending report
while the loop waits for capacity or a response, so a fast clock or slow peer cannot create an
unbounded tick queue. The node-wide progress quota bounds attempts across every domain and peer.
Liveness, relay admission, cancellation and the relay acknowledgement stream retain their
independent capacity.

The receiver opens delivery with `domain_clock_attach`, a management request in the same progress
subquota. Like a progress request, it waits for its answer for as long as its authority and the
connection to it live, and only the authority's answer, liveness, a replacement or shutdown ends
it. It names its full process identity, domain,
installed runtime revision, lifecycle generation and addressed authority fence. It attaches once
its local installed-clock phase reaches that revision, ahead of graph readiness, and replaces the
attachment after a newer installation or authority reassignment. A receiver whose graph preparation
waits on a departed node can therefore still receive progress.

The authority checks the authenticated node name, addressed fence and installed revision. The
request's own connection proves the receiver's run: the authority keeps that connection's process
epoch with the attachment and reads no gossip or availability view. The typed receipt distinguishes
acceptance, registration, a foreign target, a superseded target, a superseded authority and a stale
revision. Registration answers a request that names a revision newer than the one the authority last
installed its clocks for, or addresses a clock committed to the authority that it does not run yet,
while the authority holds no clock at the addressed fence: the authority keeps it, at most one per
receiver node and domain, and accepts it itself once it runs a matching clock, or drops it once its
installation shows it cannot. Every other
answer is final, so the receiver never asks again while its request stands. Equal repeated requests
are idempotent; a newer attachment cancels the preceding delivery lifetime, and an older request
from the same receiver incarnation cannot replace it. A replacement incarnation inherits no
installed revision from its predecessor and must meet the authority's minimum revision. A
reassigned authority begins without targets. Every accepted attachment has a delivery task, and a
newly attached or reconnected target receives the newest retained frontier. A delivery waits while
its receiver's run is not connected or membership does not list it live. Another connected run of
the receiver's node ends the attachment, and so does membership no longer listing the node while no
run of it is connected. Attachment metadata is bounded by current members and connected joiners, one
incarnation per node name.

An attachment accepted while the producer reads membership and the interconnect's runs invalidates
that observation before it can prune targets. A delayed handler also cannot replace an accepted
newer receiver incarnation. These checks keep an accepted attachment alive without asking its
receiver to send an already successful request again.

This includes retries whose preceding acceptance reply was lost: the first duplicate overlapping
the observation invalidates it without replacing its lifetime. Later duplicates in that read, and
duplicates outside a read, send no redundant notification.

A progress request that fails on the way is sent again with the newest frontier, as [Sending A
Request Again](#sending-a-request-again) describes: as soon as a connection to its receiver can
carry it, or after the retry back-off while the connection that carried the failure stays, and the
end of the receiver's run ends it. An attachment that fails on the way is sent again the same way.
If the transport withdraws the authority before a receipt, the sender waits for the authority to
return while the request still names the installed clock. A typed receipt ends the request,
including registration, which the authority settles itself. Installing a different request or
stopping the receiver cancels the pending request and its waits.
Revision installation reaches the authority directly through attachment.

The authority retains the authenticated receiver transport's process epoch with its attachment.
Each progress request checks that epoch on the selected connection lease before sending, so a
retained delivery cannot reach a replacement process under the same node name. The recurring wire
report retains its typed logical and UTC timestamps and contains no process-local monotonic instant.
The receiver authenticates the reporting node and applies the committed generation, revision,
authority, and fence checks before retaining the frontier. A stale, duplicate, reordered, or
superseded report cannot replace the mapping or move logical time backward. See
[Domains And Time](./domains-and-time.md) for clock semantics outside the transport boundary.

## HTTPS Listener Installation

Every node's HTTPS listener presents the TLS VHOST certificates of the runtime revision that node
applied, and it installs them before it reports that revision prepared. The node records the
listener's latest installation, the revision it was made for and whether it installed or failed
with the node's own description, in its [application progress](#application-progress) record, in
the same change as the revision it prepared or failed to prepare. A command that creates, changes,
or drops a VHOST confirms the installation through a barrier over those records, like every
[command barrier](./command-completion.md#all-live-node-barriers): it reads them through the
reports the leader holds, the leader's view and the records it follows, and asks no node again on a
timer.

An incarnation whose latest installation was made for the command's runtime revision, or a later
one, answers the barrier: an installed one completes it, and a failed one ends the wait at once, so
the command reports the failing node without waiting for its deadline. An incarnation whose latest
installation was made for an earlier revision, or that has attempted none, is pending. A restarted
incarnation starts with no installation and counts only once it installed in its new run. The
command's completion deadline bounds the whole confirmation and is its only timer.
[The `DYNAMIC` TLS Refresh](./resource-versions.md#the-dynamic-tls-refresh) defines what every
listener presents and how a failed installation fails or rolls back the command.

## Application Health And Availability

An established HTTP/2 connection and a successful transport `PING` show that bytes can move; they
do not show that the peer application can accept work. Nervix therefore probes application health
through a typed management request with reserved liveness capacity.

A peer becomes a health target and an outbound target once discovery publishes its interconnect
endpoint. A target with no usable endpoint is neither probed nor dialled, and its availability stays
unknown until discovery publishes one. A previously established target remains eligible for probes
and outbound connections through a Chitchat liveness loss while application health still has an
observation of it from the node-unavailability interval, as described below. A different
incarnation or advertised endpoint must establish a new target. Only a node's newest incarnation
says where it is dialled. A restarted node stays live in gossip under its earlier run until that
run is declared dead, and Chitchat keeps probing the address the earlier run advertised for a while
after that. Neither moves the node's target back to that run: a probe restores a target only for a
node that has none, and otherwise reaches the node where it runs now.

Every node also probes every member of the committed Raft membership, whether or not discovery lists
it. A member discovery gives no target is probed at the endpoint gossip last knew for its recorded
run or a later one, and otherwise at the endpoint the membership records for it. The run a member's
committed record names is **present** to this node from its first answer until its probes have
failed for the whole node-unavailability interval, or a later run of the node answered. A member
whose recorded run is present is live to this node whatever gossip says of it: it keeps an outbound
target and its connections like a discovered peer. A member whose recorded run this node has not
probed yet is live to it too, until the first probe of that run ends. A node that has just started,
or whose member has just recorded another run, has no evidence that the run is gone, and its first
health round can come before gossip introduces every member. Leaving such a member out would end
every exchange it has open with this node as if it had left the cluster: a relay batch this node
already took from it would be cancelled, and its sender, told nothing, would wait for the batch's
outcome until its admission bound. Any other member discovery gives no target, a member not probed
yet included, has one for the probe alone, so a member that answers again is found whether or not
discovery finds it first. That target stays as it is, with its connections, through every health round, so a probe
never waits for a connection that is being replaced under it. While it is not connected its name is
dialled on the retry back-off, and as soon as the least spacing between two dials allows when the
node's own gossip reaches this one or when it becomes live again. The address it announced is
dialled only [once it is live](#when-a-peers-name-does-not-lead-to-it). A probe is the one exchange
besides discovery's own that does not require its target to be live, because its answer is what
tells.

Each health round probes every peer together, with one probe for each peer: a peer's management
connection reserves liveness streams of its own, so a probe never waits behind another peer's. A
probe's total deadline is the probe timeout, a tenth of the node-unavailability interval: one second
at the default ten seconds, so a round ends within one probe timeout however many peers the node
has. Results are published as they complete, so a silent peer delays only its own observation.
The next regular round begins one `--control-plane-health-probe-interval` after the previous round
finishes, one second by default. Gossip updates remain pending while those bounded probes finish and
start the next round immediately afterward. They never cancel an in-flight round: repeated gossip
updates must not prevent an unreachable peer's deadline from becoming a failed observation.

Every result is bound to the exact certificate node identifier, discovery incarnation, endpoint
generation, advertised address, and observation time that were targeted. A healthy response must
return the same application identity. If discovery replaces the incarnation or endpoint while a
probe is running, its late result is ignored. The same result is bound separately to the run the
node's committed record named when the probe was sent, and is ignored there once another run is
recorded.

A failed probe of a discovered peer records its exact target and complete typed request-error chain
at debug level. A response with a different application identity records the target and returned
identity at the same level. These diagnostics do not change availability classification or the probe
deadline.

Health observations distinguish:

- **Healthy:** the current target returned the expected application identity within the deadline.
- **Failure:** the current target returned an error or did not answer within the deadline,
  including a target whose advertised host does not resolve and that is not reached at the address it
  announced either.
- **Capacity exhausted:** the probe could not obtain its reserved local capacity.

A missing, stale, or capacity-exhausted observation produces unknown availability. It does not mark
a peer unavailable and does not extend a previous run of failures. Only continuous, fresh failures
for the configured node-unavailability interval produce unavailable status; a healthy observation
resets that run. Consensus membership continues to use the cluster topology established by gossip.

The node-unavailability interval is installed live from the committed cluster parameters. A changed
interval wakes retained health waiters, which recompute their next monotonic transition using the
installed value. Republishing an unchanged interval does not wake those waiters. A node observes
each peer again at most one health-probe interval plus one probe timeout after its last
observation, so the node-unavailability interval must exceed both together on every admitted node.
[Node Settings](node-settings.md#committed-parameter-changes) describes how a commit, a node
announcement and a node start refuse a value that does not.

Runtime availability retains a previously discovered incarnation that gossip stops listing live only
while its latest application observation is younger than the node-unavailability interval and has
not made it unavailable. A healthy, briefly failing, or capacity-refused observation from that
interval keeps the peer available. A peer with no completed observation in the interval falls back
to its gossip liveness, even though no failure was recorded. A stopped peer therefore leaves runtime
availability no later than when gossip declares it dead and its last observation has aged out,
whether or not any probe to it completes.

Runtime availability also lists a present recorded run that gossip lists neither itself nor by a
later run of its node. A member that gossip never introduced, or still lists by an earlier run,
therefore takes part like any other while it answers: a command's completion waits for it, a drain
and a backup's cut reach it, and it attaches to a domain clock. Command completion, drains, backups,
domain clocks, resource replication and status read this availability. Placement does not.

`SHOW CLUSTER STATUS` exposes the interconnect address, endpoint generation, observation age,
observation outcome, and derived availability. Its `connected` status means the latest application
probe is healthy, rather than merely that a transport pool exists.

### Judging A Run Lost

Whether a member is gone is decided for placement once, by the leader, and recorded: the committed
verdict that one **run** of the node is lost. The leader judges by two facts and no others, the run
the member's committed node record names and the answers to its own probes of that run. Gossip
decides none of it, so a node whose gossip is delayed or dropped while it answers is never lost.

What a node's probes say about a recorded run is one of these standings:

| Standing | When | What the leader rules |
| --- | --- | --- |
| Answering | The recorded run answered the latest probe | A verdict about it is withdrawn |
| Unrecorded | A later run of the node answered, which has not committed its record yet | Nothing: the node is there, and its record ends any verdict |
| Failing | The latest probe failed, for less than the node-unavailability interval. An earlier run answering is a failure of the recorded one | Nothing yet |
| Silent | Probes failed without a break for the whole interval | The run is recorded lost |
| Unknown | No probe within the interval decided anything: none completed, or this node had no capacity to send one | Nothing |

The failures must be continuous and fresh by the rule above: an answer, a probe that decided
nothing, or a gap as long as the interval starts them over. Every node probes every member and keeps
its own standings, so a new leader judges from what it already observed. It keeps each verdict it
finds until its own probes refute it, and records a new one only once its own probes have failed for
the whole interval. A process that has just started observed nothing yet, so after a whole-cluster
restart each voter has the whole interval from the new leader's first failed probe to answer, and no
further grace.

The leader judges when a probe result or a committed placement input changes, at the next silence
transition, and when Raft reports new leadership or membership. It proposes each change under
the tenure that judged it. A new leader judges after it has [caught
up](./consensus-storage-and-replication.md#a-leaders-catch-up) with what its predecessors committed,
so the recorded runs and the verdicts it judges by are the cluster's.

Consensus can refuse a proposal for a cause that refuses every proposal alike: the leader could not
confirm its lease, or its retained log has no room. The leader then proposes nothing more until
consensus reports the progress that can clear that cause, a majority acknowledging it again or a
purge that makes room, or until leadership or membership changes. A probe result, a placement input
or a silence transition that arrives meanwhile changes only what it would propose, so it wakes
nothing, and the next judgement reads the probes and the committed state as they stand by then. A
leader cut off from the majority therefore proposes a verdict once and logs its refusal once,
however many rounds its probes run, and records the verdict as soon as a majority confirms its lease
again. Any other refusal clears with what the leader already waits on: a new term or membership, or
another run's committed record. The verdict records the run,
the leader's clock when it recorded it and the leader's term. It is refused once another leader
leads, when the node is no member, or when its committed record names another run. The first verdict
about a run stands until it ends: the leader withdraws it when the run answers again, and a newer run
that commits its record, or removing the node, ends it with the record of the run it judged.

A new round of health probes starts immediately at startup, after gossip or a committed placement
input changes, or when the health round cadence is due. A node joining through a peer keeps its
transport's initial live set unpublished until it has a peer to reach.

Node-record and runtime-admission requests ask the receiving node for a capacity notice. A busy
receiver sends an HTTP/2 429 response with the capacity notice header and keeps that response
open. Once a request slot is free, it ends the response normally, telling the sender to try again.
The original stream limit bounds the number of pending notices. A reset or a closed connection
ends the notice and lets the sender observe peer or leadership changes.

A node that starts can know of an election before the new leader's own Raft metrics show it. A
leader asked for a runtime-admission read therefore holds the request until it sees itself leading
and a majority confirms the read. The asking node withdraws the request once it sees that
leadership end, and asks the next leader.

`raft.lost_nodes` in `SHOW CLUSTER STATUS`, the `lost` state of `SHOW NODES` and the `lost` line of
`DESCRIBE CLUSTER` show each verdict with its run, since when and the leader term, apart from the
node's cordoned and terminating states. [Control
Plane](./control-plane.md#planned-ownership-handoffs-and-failover) describes what placement does
with a verdict.

## Application Progress

The progress operations share reserved management progress capacity, and each waits for its answer
for as long as its peer and the connection to it live:

| Request | Direction | Result |
| --- | --- | --- |
| `application_progress` | Reporting incarnation to its observed leader and term | A typed receipt for its newest progress record |
| `application_revision` | A node's exchange with a node whose record its barriers follow | That node's progress record, once it differs from the record the request holds |
| `application_completion_peers` | A follower's exchange with the leader of the term it observes | The leader's identity and term, required incarnations and received progress, once they differ from the view the request holds |
| `domain_clock_attach` | Installed clock receiver to its authority | A typed attachment outcome for the addressed authority fence |

The last operation establishes [clock delivery](#domain-clock-progress). The first three carry the
observations the [command barrier](./command-completion.md#all-live-node-barriers) uses. The barrier
keeps its command deadline, which bounds its whole wait and is its only timer: a slow live peer
costs the barrier latency, and liveness ends a request to a peer that is gone. A node that waits in
the background for [another node's part](./command-completion.md#waiting-for-another-nodes-part) of
a revision follows the same observations with no deadline. So does a description that waits for the
owner of a [unit it counts](#state-count-operations).

Command completion reads the leader's effective availability view through the
`application_completion_peers` management progress request. The response names the leader's
incarnation, Raft term, the required process incarnations, and the application progress the leader
holds for them: its own record and the latest report each other required incarnation sent it. A
follower uses the response only while its own Raft leader and term still match, and includes its own
incarnation, with its own record, in the barrier. Failure to reach the leader leaves the command
pending. This avoids conflicting completion sets when application health is asymmetric: a
connected follower may still probe an unreachable peer successfully after the leader has retired
that peer. Revision progress requests remain bound to the reported incarnation.

Application progress is one record per process incarnation: the authoritative revision it applied,
the runtime revisions it prepared and made ready, the runtime revision through which its
domain clocks match the committed ones, the newest runtime revision it failed to prepare with
the reason it rendered, the latest installation of its HTTPS listener, and, until it prepares its
first revision, the newest runtime revision whose graphs it could not build. A phase is absent until
the incarnation reaches a revision in it and only advances, and a new incarnation starts with every
phase absent and no installation. A failure holds until the incarnation prepares that revision or a
later one, and a failure of an earlier revision never replaces a later one. An installation of a
later revision replaces the one held, whether it installed or failed, and an earlier one never
does. The consensus applied revision, the runtime applicator and the domain clock installer are the
record's only writers. The runtime applicator records the listener's latest installation in the
same change as the revision it prepared or failed to prepare, since the listener installs a
revision just before its incarnation prepares it, so one report carries both. The clock installer
also uses its local installed phase to open domain clock delivery with each remote authority through
`domain_clock_attach`, ahead of graph readiness.

Each node reports its record to the Raft leader it observes in an `application_progress`
management progress request whenever its record changes, a phase advancing or a failure or a
listener installation being recorded, or the leadership it observes changes. The
report carries the record and the leader and term it addressed. One report is in flight at a time
and carries the newest record, so a burst of advances costs one report per round trip. The leader
holds a report only when the connection's authenticated node is the node the report names and the
leader leads the addressed term, and answers `Accepted`, `NotLeader` or `ForeignReporter`. A node
learns of a leader only from that leader, which may lead a term before it observes that it does, so
a node that observes no leader, or a term earlier than the addressed one, answers once it observes
the addressed term or a later one, and `NotLeader` is final for the tenure the report addressed. The
leader keeps the latest report of each incarnation, merges a late report without moving a phase back
or taking an earlier failure or listener installation, ends a held failure once a report prepared
its revision, and keeps reports only from the incarnations its availability view holds live, besides
the reporter. A barrier reads a report only for an incarnation its leader view names, so a late
report from an earlier incarnation of that node completes nothing. A report stays owed until the
leader of the tenure the node observes holds it. One that fails on the way is sent again when the
link to the leader returns, as [Sending A Request Again](#sending-a-request-again) describes, and
one the addressed node refused because it does not lead that tenure is owed to the next leader the
node observes. A change of the observed leadership abandons the report in flight and owes the newest
record to the new leader. A report refused as another node's is a defect, logged at warning level
and not repeated. A held report wakes the leader's barriers at once.

Every node keeps open the exchanges its waiting barriers need, shared by all of them: one
`application_completion_peers` exchange with the leader it observes, while it does not lead itself,
and one `application_revision` exchange with each node whose record a barrier follows, addressed to
the newest incarnation any barrier follows there. A barrier follows the record of every participant
it still waits for, so a participant completes through whichever of its report to the leader and
its own answer arrives first; the leader's own record travels in the leader's view, which answers
each change of it, so no barrier follows it separately. Each request names what its node holds, the view or the record the
last answer carried, and the answering node holds the request until its answer would differ. The
leader registers for a report, an advance of its own record, a change of its availability view and
a change of its leadership before it reads its view, and the asked node for an advance, a recorded
failure or a recorded listener installation before it reads its record, so a change between the
read and the wait answers the request.
A node answers a view request with nothing once it observes the addressed term, or a later one,
without leading it, and holds one for a term it has not observed yet, as it holds such a report.
One answer is in flight per exchange and carries the newest view or record, so a burst of reports
costs one answer per round trip, and the exchange is sent again after every answer. A request that
fails on the way is sent again when the link to its node returns. A record exchange ends once its
node answers from another incarnation or leaves the cluster, and a view exchange follows each new
leader the node observes. An exchange no barrier follows any more ends, which resets its stream, so
the node that held it stops waiting on it. While nothing changes, a waiting barrier sends nothing,
and an open exchange has no deadline of its own: it lives as long as its peer and the connection,
as [Liveness And Deadlines](#liveness-and-deadlines) requires.

An open exchange holds one of its connection's eight progress slots for as long as a barrier waits,
and counts in `nervix_interconnect_held_requests_total` rather than among the progress requests
whose round trip is latency.
Whatever the number of its waiting barriers, a node holds at most one view exchange and one record
exchange on each peer connection, and at most one report on the connection to the leader, so at
least five progress slots of every connection stay with `domain_clock_attach`, relay status and
entity drain exchanges.

These progress shapes are part of the [wire contract](#wire-contract-and-payloads). A node of
another wire contract is refused at join, so a cluster moves to them through a coordinated stop and
start with every node on the same version, never a rolling restart.

The public progress-report qualification holds the two followers' revision replies after sampling
and a peer's health reply. One client connects before those faults, then creates a user, creates a
relay and reads cluster status in order within one twenty-second harness budget, through the
reports the followers send the leader and the leader's view, which reaches the followers' barriers
while the record exchanges stay held. The budget includes margin over the measured multi-stage
completion under parallel bulk load; it is not a product deadline. The retained client status must
name the new relay's owner before releasing any reply. A separate direct status request to node-1
checks that node-3 is connected while the replies remain held, so a client redirect cannot
substitute another node's peer table. A controlled leader-transfer case checks that a probe
redirected to node-3 identifies node-3 and reports its connected node-1 peer. The adjacent
health-only qualification keeps its nine-second sequential probe.

A second qualification holds both the followers' reports and their revision replies: a relay
creation waits, and completes once either path is released, measured from the release rather than
inferred from silence. Released reports reach the leader's view and its held answer to the
followers' view exchanges, and released replies answer the held record exchanges.

Three qualifications cover the exchanges themselves. While a relay creation through a follower
waits on a peer whose reports and replies are held, the follower completes at most two progress
requests in three seconds, counted by `nervix_interconnect_requests_total` and
`nervix_interconnect_held_requests_total`, and the creation
completes once the peer's reports reach the leader. With the Raft heartbeat and
`control-plane-runtime-state-retry-interval` both set to a minute on every node, the same creation
is confirmed within three seconds of the release, so neither setting paces a barrier. When the link
to the leader breaks under a follower's released report, the report is sent again once the link
returns and the creation completes, measured from the second follower's release.

## Connection And Credential Lifecycle

A preconnected pool slot that fails dials again after the retry back-off of [Sending A Request
Again](#sending-a-request-again): 200 milliseconds at first, doubling to five seconds by default.
Its present wait ends early when membership reports its member live again, when a member whose
target was kept through its silence is heard from, and when such a member stops being kept, as
[Application Health And Availability](#application-health-and-availability) describes, but never
sooner than the first pause after the slot's previous dial. That first pause stays the least spacing
between two dials of one slot, so a peer that flaps, refuses dials or keeps gossiping while it
refuses them is dialled no more often. A slot that also dials [the address its peer
announced](#when-a-peers-name-does-not-lead-to-it) spaces the dials to it the same way, on a retry
back-off of their own. A peer removal, incarnation change,
or advertised endpoint change retires the old target and cancels work tied to its slots. New
operations use only the new target generation. A new DNS answer for the same advertised endpoint, or
another address announced for it, is not a target change: it leaves established connections in place
and is used by the next connection attempt.

Each established HTTP/2 connection sends a protocol ping every half of the committed
`NODE_UNAVAILABILITY_TIMEOUT`, five seconds at the default ten, and waits at most a quarter of it
for its acknowledgement. The outbound and inbound ends both close a session that cannot answer,
independently of the operating system's TCP retransmission timeout. Closing the outbound end starts
its pool slot's bounded reconnect; closing the inbound end releases the per-peer class slot so that
reconnect can be accepted. An exchange waits through the detection window and ends with the
connection, unless the deadline its caller named passes first.

Packet loss on a link that stays up is left to TCP. The host kernel retransmits lost packets under
its own retransmission timeout, which grows exponentially while losses continue, and the
interconnect does not tune it. An exchange over a lossy link therefore takes as long as its
retransmissions, unless the connection's liveness ping goes unanswered meanwhile, which closes the
connection, or the deadline its caller named passes first, which fails the exchange as
`DeadlinePassed`. Nervix sets no bound on how long such loss delays the traffic the link carries.
[A Quorum Over A Lossy Link](./consensus-storage-and-replication.md#a-quorum-over-a-lossy-link)
describes what it means for commits.

Interconnect certificate, key, and CA files are one credential bundle, which a node reads again only
when SIGHUP asks it to [reload its files](node-file-reload.md). The operator
signals once every file is installed, so a multi-file update cannot install a mixed generation. A
candidate replaces the active bundle only when it is complete and valid, and only when every other
file the reload reads passed its check too. Valid means it passes every check startup makes, as
[Peer Identity And Authentication](#peer-identity-and-authentication) lists them, its own chain
included, judged once the candidate is read and again at the one point where the transport publishes
it. An invalid or partially written candidate refuses the whole reload: the current credentials stay
active, the node logs the refusal, and nothing tries again until the next SIGHUP. A candidate that
holds the bundle in use changes nothing, and no connection is retired for it.

TLS loading identifies the CA certificate, node certificate, or node private key by kind and keeps
PEM parsing failures as typed categories. Error reports and reload logs omit credential file paths
and malformed PEM input bytes.

After a valid replacement, new outbound pools use the new credentials and existing inbound HTTP/2
connections begin graceful shutdown. Each finishes the exchanges it carries while the peer that
opened it already sends its new requests over the next connection, as [Traffic And Resource
Isolation](#traffic-and-resource-isolation) describes. A replacement whose trust anchors differ
changes the node's trust-root fingerprint: the node republishes its prerequisite record, logs
`published the trust root of the reloaded interconnect credentials` at `info`, and every later
hello carries the new fingerprint. Until a peer holds the same anchors, the connections the
replacement retired are refused when they dial again, as [The Join Contract](#the-join-contract)
describes. Certificate expiration is also mapped to a process-monotonic deadline when a connection
is authenticated, so a connection cannot remain open beyond the validity of either peer certificate
even if the wall clock later moves.

A replacement publishes the new bundle and its generation as one value, under the generation after
the one it replaces, so two replacements that race still publish distinct generations. Each
connection records the generation of exactly the credentials it authenticated with. An inbound
connection compares that record with the published generation, without a lock, whenever it accepts
a stream and whenever a replacement is announced, and begins graceful shutdown once the published
generation has moved past it. The replacement publishes before it retires the outbound pool slots.
An outbound connection set up from the replaced credentials checks the published generation once it
is established: one that checks after the publication is refused, and one that checked before it is
held by a slot the retirement then ends, so replaced credentials never outlive their replacement.

Application shutdown has four ordered phases. A server process issues the stop request that
starts them when it receives its first `SIGINT` or `SIGTERM`, and the shutdown timeout bounds the
moves of the node's units, counted from the end of its save. The stop request first marks the local process incarnation as
terminating and then closes admission on its public gRPC, connector, observability, and console
listeners, closing the client connections they had accepted; a gRPC connection closes once its
calls have ended, its sessions after delivering their endings, and is cut if it is still open two
seconds later. Its interconnect listener and
registered handlers remain available on that live node throughout the save and the moves. They
continue carrying queued and active relay payloads, admission and record acknowledgements,
runtime-state replication and checkpoints, ownership-handoff coordination, domain-clock progress,
and the schedule revisions that activate committed ownership. The save brings the work the node
already admitted to rest and writes its final checkpoints, and the moves hand the node's units to a
live replacement node when one exists, so these consumers remain available until both have ended.

The relay payload lane retains its transport admission guard for every queued or active payload.
Sender-side runtime drain accounting retains the tracked root until admission and every requested
record acknowledgement resolve; this includes roots created for ingestors in `MODE NO ACK`. Ownership
handoff does not complete until its replication acknowledgement and committed activation have been
observed. These owners keep admitted work visible while the supporting interconnect consumers are
still running.

Only once the moves have ended does terminal teardown call transport shutdown. Transport shutdown rejects new interconnect admission, cancels pool and operation waiters,
and retires every pool connection the node opened: each stops leasing and closes once its leased
streams return. Connections that peers opened to the node close at once, together with the handlers
still serving their streams, so a peer's request the node has not answered fails instead of
completing. Whatever remains when the node's task grace period, `--shutdown-task-grace-period`, passes is
then closed. Connection setup, including the name resolution it performs, and incomplete TLS
handshakes remain inside this bound. A repeated `SIGINT` or `SIGTERM` ends the process without running the rest of its shutdown,
so its peers observe its connections ending exactly as they do when the process crashes.

See [Shutdown And Recovery](./shutdown.md) for the complete phase contract, the shutdown timeout
and exit statuses, and what each ending preserves.

## Failure Ownership And Persistence

Refreshing peer targets reports a failed installation at the recovery decision before continuing
with the accepted targets. Backup capture and restore handlers retain local typed reports through
section conversion and staging, then render their causes into the fixed `RemoteOperationFailure`
reply. The wire class and its typed subject remain the caller's decision inputs.

Transport failures identify name-resolution, setup, authentication, prerequisite-refusal,
admission, encoding, decoding, flow-control, timeout, remote-response, and target-departure
failures separately. Typed remote
errors remain available to the operation owner, which decides whether a request is safe to retry.
The interconnect does not infer idempotency for arbitrary control-plane or runtime operations.
Local transport operations return `error_stack` reports. TLS and wire failures retain their typed
causes beneath `TransportError`; typed requests and stream readers add `RequestError` context while
retaining the transport report. Deadline, shutdown, quota, cancellation, relay-rejection, relay
grant refusal, and indeterminate-delivery decisions inspect the current typed context, not
formatted report text.
Runtime dispatch, relay admission-response and remote acknowledgement logs render every context
of those local reports. State synchronization, checkpoint announcement and replica catch-up logs
also retain the underlying request, placement or storage cause when their owner adds context.
When remote ACK registration cannot reserve correlation memory, the affected record's negative
acknowledgement carries the registration report chain, including its admission cause.
An answering node sends its established remote failure class or stream rejection text over the
wire; a local report's cause chain is not serialized into an HTTP/2 response.
The forwarding node resumes a relay rejection's received text as `TransportError::RelayRejected`
beneath `RemoteDispatchError::AdmissionRejected`, so alternate report display retains the reason.
When cancellation reconciliation discovers that rejection after a failed send, the report also
retains the original local send cause. The text remains an intentional wire projection, never an
input to admission or retry classification.

The exact source owners classify `RemoteRequestFailure`, `RemoteOperationFailure`,
`OwnershipHandoffFailure`, gossip refusals and resource-publication answers as fixed wire outcomes
for the compiler failure-contract gate. The responding operation retains its local contextual
report before projection. [Errors And Diagnostics](errors-and-diagnostics.md) owns that source
contract, including the distinction between a wire outcome and an operation failure.

Connections, request state, relay grants, delivery reconciliation, progress trackers, and
acknowledgement maps are never persisted. Durable control-plane state remains in consensus, and
selected runtime state remains in its owning snapshot or replication mechanism. This boundary is
why process epochs are part of relay delivery identities, why an unresolved result across a
receiver restart is reported as indeterminate, and why an acknowledgement registration names the
run of the node that registered it.

An ownership-handoff gate lease is also in-memory coordination state. Releasing or expiring that
lease, or ending it with its node's runtime, removes the runtime fence but does not report a
persisted preparation as cleaned up. Only an
exact durable discard, activation, or schedule-based reconciliation resolves that preparation.

## Observability

The consensus owner establishes a trace context containing the cluster, node and concrete local
interconnect listener address before it starts OpenRaft. Its captured core events can therefore be
assigned to one concrete listener when several isolated test clusters reuse the same node names. This
is diagnostic context; traffic classes, quotas, requests and deadlines keep their own contracts.
Debug-level contexts on unary Raft receivers carry the same endpoint into their existing API
events, before the core processes the request.
Vote and pre-vote client debug events also record send and completion boundaries and elapsed
transport time, including encoding, connection admission and response decoding. The existing
caller deadline and cancellation still own an exchange that ends before a completion event.
[Consensus Storage And Replication](consensus-storage-and-replication.md#observability) owns the
context and the replication signals.

Backup capture and inventory remain terminal request/reply operations. Their administrative
handlers log owner-local phase boundaries at `info`, correlated by domain, owner node and capture
coordination identity. Revision catch-up, cluster-state application, lifecycle checkpoints, storage
capture, staging and inventory are distinguishable in those logs; no progress frames or additional
wire state are sent. [Backup And Restore Architecture](backup-and-restore-architecture.md#observability)
owns the coordinator's timeout phases and elapsed measurements.

Each node exports interconnect measurements through its local metrics endpoint. The main groups
cover connection and stream occupancy, pending operations, setup failures and resets, quota
exhaustion, request latency, relay channels and grants, grant refusals by direction and reason,
admission wait, unresolved delivery age, and bulk-transfer bytes. Interconnect memory, CPU
semaphore waits, reactor delay, and consensus retention show whether pressure originates in transport,
execution, or the protocol using it. A connection attempt that could not resolve its peer's
advertised host is counted with reason `resolution`, and one that ended in a prerequisite refusal
with reason `prerequisite`, apart from setup, handshake, capacity, and closed failures, so a DNS
outage and a node that cannot run beside its peer are each visible as themselves. Bulk receive windows and their buffers count in `nervix_held_memory_bytes`. When they take the
node past Data, they also contribute to `nervix_data_extra_used_bytes{extra="transfer"}`.

A draining outbound connection logs the peer, traffic class and pool slot at debug level when it
waits for leases. Each blocked subquota names its outstanding leases, such as discovery on a
management connection or append on a replication connection.

Typed-request observations are labeled by the subquota a request uses: operation `liveness` counts
application health together with the other requests of that lane, `consensus` counts Raft
heartbeats, votes, pre-votes and leadership transfers, `progress` counts replaceable domain-clock
delivery and application progress reports, and `drain` counts drain-exchange operations, so their
request counts, outcomes and latency can be evaluated independently. Operation `branch_publication`
counts what partition owners tell their followers, `branch_table` the pages followers read,
`branch_claim` the claims of one partition's owner on another, `state_claim` the claims on a
processor's or a relay's state, `state_forget` the post-claim forgets, and `staging_room` the
requests for a backup's staging room, each apart from the shared placements, activity reports and
questions about a branch table. Operation `transfer` counts streamed transfers in flight on the
bulk connection. A request on a [joint stream](#joint-streams) counts there while the stream itself
counts as one leased stream however many requests wait on it. The request latency series counts
typed requests. A streamed response, such as a backup section fetch, appears in
`nervix_interconnect_pending_operations{operation="transfer"}` and the bulk-transfer byte series. A
client
producer link's opening, failure, silence, and the producers it ends or detaches are logged at
`debug` on both ends; the owning node's client-ingestor metrics count forwarded producers apart
from local ones.

Metric labels are bounded dimensions such as traffic class, direction, operation, outcome, and
reason. They do not include peer, domain, relay, branch, delivery identity, or payload values.
An owner-delivery admission failure, and an owner delivery whose acknowledgement records could not
be stored, log the domain, relay, non-sensitive branch fingerprint and target, together with the
report's retained cancellation, rejection and admission causes. The
undelivered batch and branch field values stay out of that diagnostic.
Per-batch and payload-bearing logs use debug or trace levels and do not expose sensitive field
values. See [Metrics And Observability](./metrics-and-observability.md) for the metric and logging
contract.

## Ingestor Instance Observation And Intake Gates

An ingestor describe request carries its exact `Unit`. The serving owner reports that unit's
lifetime, readiness, transient state and metrics. The reply includes typed intake counters and
the ordered `source_metrics` strings for reads, polls, endpoint outcomes, acknowledgements,
lifecycle and declared events. The asking node uses the strings for display and assembles the
description from the scheduled unit owners. The current wire fingerprint includes the required
field.

Remote emitter inspection fetches the owner-rendered `destination:` lines in the metrics reply.
For an instanced emitter, the control plane obtains the observations from the nodes that execute
its units. The labels retain their physical node and instance. [Connector Interaction
Metrics](metrics-and-observability.md#connector-interaction-metrics) owns both sections' line
formats and series lifetimes.

Entity-gate engagement carries `EntityGateTargets`: complete logical entities for model changes, or
exact `NodeUnitRef` units for ownership transfer. Lease identity includes the normalized selection
form. A drain question names that existing hold by its operation, a coordination identity or a planned move's step, and domain. Handoff
authorization checks both selection membership and
the freeze of that same unit. A sibling instance's control or ACK count cannot authorize or hold
back the selected handoff. The current wire fingerprint identifies this required request shape;
peers must use the same current contract. Its fingerprint also includes the required committed
cluster-parameter publication.

## Inferencer Unit Observation

An inferencer describe request names the domain, inferencer, execution unit and expected pinned
model fingerprint. Its receiver verifies the current model binding and that it executes that
unit. The reply carries typed branch and byte counts, publication and persistence revisions, and
the owner's confirmed progress for its current replicas. The control plane composes these unit
facts with the stored tensor declarations and placement before rendering the description.

Collection visits immutable state publications on the bounded executor, checks cancellation
between entries and reads only counts and revision metadata. It never encodes a tensor or a branch
key. Revision zero is a known baseline; absence means no progress was observed. The per-unit
revision at each stage is the highest observed branch-local revision, not a common checkpoint.
This request uses the ordinary bounded control-request transport and deadline. It neither requests
publication nor changes replication progress or gossip.

## Node Memory Observation

`DESCRIBE CLUSTER` and `SHOW NODES` show what every live node's graphs hold, with every shared buffer
counted once and a line for each kind of holder, and how much room the node's server has for more.
The node that answers the command reads its own figures and sends every other live node a
`describe_node_memory` request at once, in the Commands class. The answer is the reading the node
takes when the request arrives:

- the incarnation of the run that takes it, and when it began;
- the held total and its lines, and Data, the limit on that total;
- the RAM the operating system reports as available;
- each control group around the node's process that limits its memory: its hierarchy, its path, its
  limit, what it uses and the file cache in that.

A figure the server does not give carries a typed reason in its place. The operating system's
figures come from files, which the node reads on a shared blocking thread that is free. When every
one is taken it answers at once without them, so the request never waits behind calls that may be
stuck. The receiver works out the room from the figures, as
[How Much Room A Server Has](sizing.md#how-much-room-a-server-has) explains.

A request names a node and not one of its runs, and a node can restart while it is asked. The node
that answers the command therefore reads the live runs again after the last answer has arrived and
shows a reading only for the run that took it. For a run that did not take the reading it has, a
node that joined after the question went out or a request that failed, it shows the reason in place
of a reading.

Gossip never carries these figures and no node publishes them on a timer. Like every typed request,
this one has no timer of its own either: it ends with the peer's answer, or when the transport's
liveness gives up on the peer. The `node-memory-wire` Bolero target checks the request and every
answer through the production typed-request codec.

The request and its answer are part of the [wire contract](#wire-contract-and-payloads). A node of
another wire contract is refused at join, so a cluster moves to this observation through a
coordinated stop and start with every node on the same version, never a rolling restart.

[Memory planning](memory-planning.md) asks for the same readings. `COMMIT` of a change that can give a
server more to hold, `DESCRIBE TRANSACTION`, `RESTORE` and its dry run ask every live node at once
before they choose servers and check what fits. So does the leader when an input reports its partitions
for the first time or reports another number of them. Queueing a statement in a transaction asks nobody.
All of them wait as described above, and a node that gives no reading is shown as a server whose room is
not known. The readings are no part of a transaction's [preview
identity](transaction-quiescence.md#coherent-preview-and-guarded-commit). `DESCRIBE DOMAIN` gets the same
reading with [what the domain holds of it](#domain-memory-observation).

## Domain Memory Observation

`DESCRIBE DOMAIN` shows what every server holds for the domain beside what is planned for it ([Read What A
Graph Holds](memory-planning.md#read-what-a-graph-holds)). The node that answers the command reads its own
figures and sends every other live node a `describe_domain_memory` request with the name of the domain, all
at once and in the Commands class. It doesn't choose the nodes by the schedule, because a node that runs no
part of the domain can still hold rows for a subscription or a replica's copy of state. The answer is what
the node reads when the request arrives:

- the node's [memory reading](#node-memory-observation), which covers all its domains and names the run that
  took it;
- what the domain holds there. That is one figure for each physical memory, in which every shared buffer
  counts once, and for each graph node in each memory its own bytes, the bytes it keeps by reference, its
  limits with their use, and the buffers of its connector, each measured or named as not measured. This part
  is absent when the node runs no part of the domain and holds nothing for it.

A node adds the units of a graph node up before it answers. So an answer grows with the graph, and not with
its partitions or branches, and it carries no payload and no branch key. An answer that passes the payload
limit of the class, which takes a graph of thousands of nodes, fails its request.

The node that answers the command reads the live runs again after the last answer, and shows an answer only
for the run that took it, as for a [node's memory](#node-memory-observation). A live node that gave no
answer has a row with the reason, whether or not a part of the domain is planned for it, because nobody can
say what it holds. So has a node that is not live and is to run a part of the domain or keep a replica of a
relay with materialized state. Its row names those relays, because a replica keeps their rows in memory and
the plan does not count them. The figures these rows belong to then read `at least`. What a node answered
before is never shown in place of a missing answer, because no node keeps it. Figures of a node that pass 64
bits when they are added to those of the others are refused, and its row says so.

Gossip never carries the figures and no node publishes them on a timer. The request has no timer of its own:
it ends with the peer's answer, or when the transport's liveness gives up on the peer. The
`domain-memory-wire` Bolero target checks the request and every answer through the production typed-request
codec. The [whole-node simulation](interconnect-simulation.md)
`whole_nodes_add_up_what_a_domain_holds_or_name_the_server_they_miss` holds an answer back, crashes a server
that owes one and restarts it while another question is still open. The request and its answer are part of the
[wire contract](#wire-contract-and-payloads), so a cluster moves to this observation through a coordinated stop
and start, as it does for a node's memory.

## Live Branch Counts

`DESCRIBE DOMAIN` shows how many branches live under each parametrizer beside its `MAX BRANCHES`. Only
the owner of a partition knows how many branches the partition holds, so the node that answers the
command counts those of the partitions it owns itself. At the same time it sends every other live node
that owns a partition of the domain a `count_branches` request, in the Commands class.

The asked node answers with each partition it owns: the parametrizer, the unit, the partition epoch it
owns the partition in, and its branches. That counts the branches that take input and those that finish
what they hold before they end. While nodes change over to another partition epoch, a node can own the
same partition in both, and it answers for each. An answer names no branch key.

An answer counts only while the run that was asked is still live after the last answer came. A node that
restarted in the meantime lost its branches with its former run, so nobody counted those of its partitions.

The node that answers the command counts only the partition and the epoch the committed schedule names.
It adds the partitions up, and says beside the sum how many partitions nobody counted and why: no
server runs them, the server that runs them is not live or gave no answer, or it has yet to install
them. The sum then reads `at least`. During a transition to fewer partitions a branch can briefly live
in two partitions, so the sum can exceed `MAX BRANCHES`.

The counts are taken when they are asked for. Gossip never carries them and no node publishes them on
a timer. Counting takes the owner's lock once for each partition, as every other step of the owner
does, and never waits for work of a branch. The request has no timer of its own: it ends with the
peer's answer, or when the transport's liveness gives up on the peer. The `branch-counts-wire` Bolero
target checks the request and every answer through the production typed-request codec.

## Waiting Senders Of A Relay

`DESCRIBE RELAY` shows how the relay's senders wait ([Waiting
Senders](metrics-and-observability.md#waiting-senders)). A sender waits on the node that owns the
relay or on a node that sends to it, and the schedule does not name the nodes that send. The node that
answers the command therefore reads its own senders and sends every other live node a
`describe_relay_waits` request at the same time, in the Commands class.

The asked node answers with each unit of the relay that it owns, or that it had a sender for in the last
fifteen minutes: how many senders wait there now, and the 50th, 90th and 99th percentile of how long its
sends waited in the last minute and in the last fifteen. A window without a send has no percentiles. An
answer names no branch key.

The command shows one line for each node and unit. It adds nothing up, because percentiles of several
nodes cannot be combined into one. A node that gives no answer has a line with the reason instead.

The figures are read when they are asked for. Gossip never carries them and no node publishes them on a
timer. The request has no timer of its own: it ends with the peer's answer, or when the transport's
liveness gives up on the peer. The `relay-waits-wire` Bolero target checks the request and every answer
through the production typed-request codec.

## Cluster Parameter Observations

The existing authenticated gossip exchange publishes a coherent `cluster_parameters` value: the
committed parameter record and the optional record installed by that node. Revisions are positive;
a running revision cannot exceed its committed publication or name different values at the same
revision. A delayed committed observation leaves a newer publication intact.

A returning node obtains its construction policy from a live peer publication and gates graph
installation until its applied Raft record reaches that revision; equal revisions must contain
equal values. The interconnect simulation qualifies this encoding and catch-up decision under a
partition over the real transport, without claiming whole-node Raft or Fjall crash simulation.
[Node Settings](node-settings.md#committed-parameter-changes) owns policy application.

## State Table Page Operation

[State Tables](./state-inspection.md) describes the read this operation serves: the order of its
rows, the coordinator that asks one unit after another, the reply it assembles and its refusals.

`read_state_table_page` is a process-targeted Bulk stream request on the `transfer` subquota. It asks
the owner of one execution unit for the next rows of one state table, whichever kind of node keeps
the table. The request names

- the domain, the table (a materialized relay's records, or a processor and one of its tables) and
  the unit;
- the committed control revision the read was planned by, the fingerprint of the entity's schema,
  the partition epoch and the partition count of that plan, and the exact owner process;
- which copies to read while keys move between partitions, and whether to name every branch the page
  comes to, so that the reader can compare the copies of several units;
- the optional `WHERE` condition, as a structured `Expression`;
- the position to go on from, and the last branch the page may read;
- the most rows and encoded bytes, and the encoded bytes the reader has free memory for;
- how long the owner may look for rows once it has something to answer with. How long the page may
  wait for others before that stands [beside the request](#wire-contract-and-payloads), so that the
  wait for memory to read the request in counts as well.

The owner checks that it is the process the request names, and waits until it has applied the
revision the read was planned by. If the state it has applied gives it the unit, with the schema,
the epoch and the count of the request, it also waits until it has installed the unit as that state
places it and has the [branch tables](./data-plane-concurrency.md#finding-the-branches) the page
walks. It waits before it takes any memory, and within the time its page has to wait. Then it
checks the table, the schema, the epoch, the count and that it runs the unit. A later revision alone
refuses nothing, since a read asks for the same state under any committed schedule that leaves these
as they were. When one of them changed and the owner has applied a later revision than the read's,
it answers `Superseded` with that revision. The reader waits until it has applied it too and [plans
the read again](./state-inspection.md#when-the-schedule-changes-during-a-reply). A `Superseded` that
names no later revision than the request's is malformed, because the reader would plan the same read
again without end. Without a later revision the owner's refusal stands, as `owner_unavailable` or
`not_ready`, and never as a stale continuation, because only the reader judges its token. An owner
that finds everything as the read has it reads the page as [Data-Plane
Concurrency](data-plane-concurrency.md#state-table-reads) describes and encodes its stream, both as
one attempt. The owner bounds page scratch to twice the working set of one snapshot section and
its transfer chunk. The page draws its own buffers from that bound. Any stored state it opens
follows its state-read and Data admissions. With each row it takes, the page sets aside what the row
adds to the reply: its place in the descriptor, the bytes of the body that will carry it, a bit for
each of its values and list elements that can be null, that body's Arrow framing and the job that
computes its digest. Once one row lacks a value, a body says of every row whether it has that value,
so the rows with it count the bit as well. Every column of the table adds to the framing, and
nothing bounds how many a table has, so the page measures it for the table it reads and estimates
nothing. A row whose share of that has no room ends the page. The reply is therefore encoded from
memory the page already holds, and never waits for memory while it holds a body.

The stream has an eight-byte little-endian descriptor length, a bounded typed rkyv descriptor and
the rows as native Arrow snapshot sections, in row order and each within the owner's snapshot
section bound. Rows whose section would pass the bound travel in halves until each part fits. The
descriptor carries

- the branches of the page in key order, each with its typed key fields and the number of its rows;
- the position of each row in its branch, one list for the whole page. Kinds with one row per branch
  have none;
- how far the owner came: to a position, or to the end of the unit;
- the exact byte length and SHA-256 digest of each section.

A refusal gives only its reason, without a descriptor or a section. An owner whose time to wait was
over before it had looked at anything has no page and no refusal: it gives the request back with the
bare status that says so. That also covers a refusal whose own few bytes found no memory in time, so
the reader learns the reason when it asks again.

A descriptor travels as one message, so the owner also ends a page before the descriptor would pass
the class's payload bound. A page whose sections together pass the request's byte bound, or a single
row whose own section passes the snapshot section bound, is refused as `reply_too_large`. No
operator payload crosses the interconnect as Row frames or row maps; the reader writes Row frames at
the session reporting boundary.

The reader takes its memory one step ahead of what spends it. It reads the descriptor's length and
admits what the descriptor's bytes and decoded value take. Once the descriptor is decoded, it checks
it against the request: no more rows than it asked for; a position for each row, of the kind the
table names its rows by and in ascending order within each branch; one row at most for a branch of a
kind that keeps one; a branch without rows only when it asked for every branch; and a position the
read has not come to before, since a read that asked again from the same position would never end.
Then it admits everything the sections take on its node, each section's exact length and its
decoder's charge, before it reads any of them. Each admission holds nothing charged while it waits
for room. It may wait as long as the read's time limit, counted from when it begins to wait: the
owner may have looked for rows until the reply's time was over, and what it found is not given up
for memory that others hold only for a moment. A page the reader's whole Commands class could never hold
is refused at once as `reply_too_large`. One that finds no room in that time counts as a page that
has looked at nothing, so the reply ends with what it has. Receiving and decoding then draw only on
that memory: the stream copies its bytes straight into it in exact lengths, every digest is verified
before its section is decoded, each section is decoded with exactly the fields the reader's own
committed schedule gives the table, and the decoded rows keep the memory until they are presented.
When the reader writes them as Row frames, it also holds the branches to the order of their keys,
the first row to one behind the place the read goes on from, and the end of the page to one that no
row lies behind. A page that breaks one of these rules is malformed, and the read is refused.

The reader names one end for everything the page waits for before it has looked at anything: a free
stream to the owner, memory to write the request in, memory at the owner to read it in, and whatever
the page itself waits for there. It builds the request only once it has the stream, so the request
carries the time that is left by then. Say other work holds all of the owner's Commands memory for a
minute. The owner then cannot even read the request, and still gives it back in time, because that
answer needs no memory.

Nothing cuts off a page that has looked at something. The owner ends it by the time the request
gives it for looking, though encoding the answer can still wait for a processor permit, and the
stream is received without a deadline. So only the owner's end, which liveness and membership
report, leaves a request unanswered, and the read is then refused as `owner_unavailable`. A reader
that is told to stop waiting resets the stream, which ends the owner's work for it.

A reader whose request has waited in vain asks its [link](#the-link-to-each-member) to the owner.
With a connection, the page counts as one that has looked at nothing, and the next reply asks for it
again. Without one, the read is refused as `owner_unavailable`. A read that fails or is cancelled
leaves nothing behind: neither side keeps a cursor or a page between two requests.

## State Count Operations

A `DESCRIBE` summary counts the state of a unit and reads none of its rows. Its three operations are
process-targeted typed requests in the Bulk class, on the Snapshot subquota, without a deadline of
their own, as [Liveness And Deadlines](#liveness-and-deadlines) states: the serving node waits for
an owner for as long as it lives.

`count_processor_state` counts one unit of a deduplicator, reorderer, correlator or window
processor, and `count_materialized_state` one unit of a materialized relay. Each names the domain,
the entity, the unit, the exact owner process and what the committed state the summary was planned
by says: its control revision, the fingerprint of the entity's schema, the partition epoch and the
partition count. An answer carries the complete counts: branches, rows, logical bytes and, for the
kinds that measure it, resident memory. The owner measures full Arrow backing allocations, so a
shared allocation counts once however many rows refer to it.

The owner answers `owner_unavailable` when the unit runs elsewhere, and `not_ready` until it has
applied the revision and installed the unit as the state it has applied places it. A later revision
serves as well, since the unit keeps the same branches under it, unless the schema, the epoch or the
count is another one. That is `not_ready` too. A serving node that is answered `not_ready` waits,
holding neither memory nor a stream, until the owner has prepared the revision, and then asks once
more. The second answer stands. The wait follows the owner's [application
progress](#application-progress) with no deadline, and ends early when the owner failed to prepare
the revision or left the live set.

While the partitions of a materialized relay move, `read_materialized_key_catalog` first asks each
unit for the fingerprints of the keys it holds, up to the memory the serving node keeps for them. A
key that an external system placed comes with the origin it was admitted under. A unit can hold keys
with and without one, while the partitions change from one kind to the other, and names them in one
catalog.
The serving node chooses one copy of each key, and each count then carries the catalog its unit
named and the keys whose copy another unit counts. A unit that holds other keys by then answers
`not_ready`.

## Declared Transport Policy

[Node Settings](node-settings.md#transport-resolver-and-database-capacities) lists the transport
capacity and deadline options and the committed per-node view.
The application root constructs transport options from those validated declarations. Bulk
receive windows retain their independent memory backing and their receiver-specific bounds.

After the authenticated binding reply, the outbound stream partition reads both h2's negotiated
maximum send-stream count and the `max_streams` capacity the peer accepted for that class. For Bulk
connections it caps `transfer` stream slots to fit that negotiated ceiling while keeping the
contract-fixed joint lanes (`shared` and `snapshot`); for every other class it verifies that the
peer's limit holds all contract-fixed lane slots. A limit unable to hold the required lanes (and at
least one `transfer` stream for Bulk) produces the typed `Http2StreamCapacity` refusal. Negotiation
runs before publication with exclusive ownership of the partition, reusing its existing semaphores.
Leasing and draining count that actual capacity, preserving the existing drain fence. h2 remains the
owner of peer SETTINGS, per-stream and connection credit, readiness, frame splitting and later
flow-control updates; Nervix does not maintain another HTTP/2 credit algorithm.

The wire routes, reset limits and control-envelope ceilings remain part of the current wire
contract. A socket submission carries at most one 16 KiB initial HTTP/2 DATA frame, explicitly
selected on both builders. Larger configured receive windows permit more frames in flight.
The retry jitter varies every pause of the retry back-off downward within the declared fraction,
never above its ceiling. Its default of zero consumes no random draws and preserves the current
retry schedule.

Both builders switch off h2's budget for small DATA frames. At its default, half the connection
window, that budget closes the whole connection with `ENHANCE_YOUR_CALM` (`too_many_data_frames`)
once the framing overhead of the small frames h2 holds unread passes it, so a serving node that
falls behind on a client consumer's smallest-bound delivery chunks would lose every stream of the
connection. Switching it off is a fixed contract: HTTP/2 flow control alone bounds what a node holds
unread from another node. The receive windows bound those bytes, and the frames too, since every
frame the budget counts carries at least one byte; h2 keeps one bookkeeping entry for each frame it
holds, so those entries follow the same bound. A peer that sends past a window ends the connection
with `FLOW_CONTROL_ERROR` before the budget counts the frame, so a budget could stop only frames the
windows admitted, such as a slow reader's backlog from a live, healthy peer. A slow or stopped
reader on a live peer therefore costs time only, as [Liveness And Deadlines](#liveness-and-deadlines)
requires. h2 takes the budget as a byte count with no way to switch it off, so the builders pass the
largest count it accepts.

Both builders also set h2's limit on empty DATA frames that do not end their stream to zero, a
fixed contract: no interconnect writer sends one. Every writer sends bytes only once flow control
grants it credit, and sends an empty DATA frame only to end its stream, which h2 does not count. h2
lets each stream send one such frame uncounted when it opens and again after each nonempty DATA
frame, counts every other one over the connection's life, including any on a stream it discards,
and closes the connection with `ENHANCE_YOUR_CALM` once the count passes the limit. A peer that
breaks the interconnect's framing therefore loses its connection at the first frame h2 counts. The
frames carry no bytes, so flow control does not bound how many a peer sends, and the limit is never
switched off.

The builders set every other limit h2 would otherwise choose itself to h2's own default at the
release Nervix pins (0.4.21), adopted as Nervix's: nothing about the interconnect calls for another
value, and declaring each one means an h2 upgrade that moves a default revises it here rather than
changing the interconnect unnoticed. A node remembers a stream it reset for five seconds, so that frames its peer
sent before it learned of the reset are dropped, and answers a frame for a stream it no longer
remembers with `RST_STREAM(STREAM_CLOSED)`, which counts toward the connection's reset limit. A
connection remembers at most twice the streams its peer may open at once, and at least 50, and
beyond that forgets the stream it reset longest ago: `max(2 * stream_slots(class), 50)` on each
outbound connection, and `max(2 * max_stream_slots(), 50)` on every connection a node accepts. Each
end announces a 4,096-byte HPACK header table, the size RFC 7541 gives every HTTP/2 connection.

A node accepts a connection before the binding names its traffic class, so its HTTP/2 server
builder advertises `max_stream_slots()`, the largest stream count across its traffic classes (for
example, `max(64, 4 + bulk_transfer_streams)`). Once the binding hello names the traffic class,
inbound dispatch limits concurrent streams on that connection to `stream_slots(class)`, and the
accepted reply announces that exact `max_streams` to the dialing peer. A request that its sender
gives up resets its stream, and one event can end every stream a connection carries. h2 reads all
frames that have arrived before it hands a stream over, so the accepting node can meet all of these
streams already reset. Past a limit h2 takes such streams for an attack and closes the connection
with `ENHANCE_YOUR_CALM`. Both builders set that limit, and the limit on streams a node resets over
its peer's errors, to twice that connection's stream ceiling (`2 * stream_slots`). A live peer that
cancels everything it has open therefore keeps its connection.

Liveness uses the running committed unavailability policy. Existing connections receive an
update through the primitive watch channel; an outstanding ping stays outstanding while its
remaining deadline changes. Relay retention derives from the total admission budget each delivery
captured, and from the installed committed `REMOTE_RELAY_TOTAL_TIMEOUT` for an owner still awaiting
membership and for the sweep's cadence; installing a revision wakes the sweep. A grant lives for its
delivery's admission bound, a progress report waits for its connection like any other send, and a
sender asks a receiver to cancel an abandoned delivery again, after the transport's retry
back-off, until the receiver answers or that delivery's retention passes. Admission lifetime, row
acknowledgements, cancellation choice and watermark ordering retain their existing owners and
guarantees.

Duplex setup selects its bound through `DuplexSetupDeadline`. Client producer and consumer links
select the active transport connection-setup budget; every other duplex stream, the consensus
append stream included, opens under its peer's liveness alone, and consensus bounds its prefix
confirmation and ordered-stream setup by its own `--raft-append-idle-bound`. The selection bounds
opening, never the stream's lifetime.

Relay metadata carries one captured acknowledgement timing group per delivery: its alive interval,
sweep interval and total admission bound. Admission progress reports use its alive interval, and
each waits for its connection like any other send. The captured group adds 48 bytes to serialized
relay metadata, included in its exact reservation. A status or
cancellation request carries the same group for the delivery it names, so a cancellation that
fences a position the receiver never granted keeps that delivery's retention, and every grant,
status or cancellation meets only the retired-channel floors of retentions at least as long as the
one its group gives. Each retained attempt and outbound correlation keeps twice the total admission
budget of its delivery, and a channel watermark twice the longest budget among the deliveries it
recorded. The current wire fingerprint
also identifies runtime and shutdown capability claims. See
[Node Settings](node-settings.md#data-plane-runtime-policy-and-capacity) for live updates and the
relationship checks applied before publication and at receipt.

## WASM State Page Operation

`stream_wasm_state_page` opens a process-targeted duplex stream on the Bulk transport's `transfer`
subquota. The `command_bytes` limit bounds its frames. It names the
domain, the WASM processor, one execution unit, the committed control revision the coordinator
planned the read at, the resolved branch selector, the key of the last entry an earlier page
returned, entry, section and byte limits, the remaining time and the exact owner process. The
opening frame also ends the request direction, so the owner can send and finish a reply as soon as
it has an answer. The owner checks that the target names its own incarnation and waits until it has
applied that control revision. An owner already past it answers `not_ready`, so the pages of one
reply never mix two schedules; a continuation is planned again, at the revision the next reply
finds. The owner then checks that it executes the unit, and reads the unit's committed lifetimes,
reset and recoveries beside what its runtime publishes of the unit's branches: the revision of each
branch's newest save, the one on its disk and each replica's. Selection, counting and the entry
limit apply on the owner, so only the selected page crosses the interconnect.

The owner streams typed rkyv records. Its first record carries the unit's summary and read origin
(the owner's identity, a SHA-256 fingerprint of the unit's selected facts, its newest lifetime and
published revision). It then sends each completed branch entry in order. A normal end reports
whether entries remain after the last one. A refusal carries the inspection's typed reason. The owner
caps the entries at what one Commands payload holds: every archived entry fits 512 bytes and 160
more for each replica the unit has, and room for two entries is left for the unit's own facts. A
coordinator refuses a page that returned no entry while entries remained and it allowed some,
instead of issuing a continuation that cannot advance. The coordinator applies
`--state-inspection-read-timeout` once for the whole read and drops the owner stream at that cutoff.
The owner uses the carried duration on its own clock to bound revision waits and scratch renders.
Each completed entry can keep flowing to the client while the owner renders the next. Branches cross
the interconnect only as fingerprints. Guest state values stay at the owner.

## WASM Processor Description Operation

`stream_wasm_processor_description` opens a duplex stream on the Bulk class (`transfer` subquota),
keeping the `command_bytes` frame limit, to a node that executes units of a WASM processor, and
names the domain and the processor. `DESCRIBE WASM
PROCESSOR` asks each such node once. The node answers from its own committed schedule: first the
lines of the metrics it keeps of the processor, then one record for each unit it executes, in unit
order. A unit's record carries its default lifetime and its latest reset, its counts over all of
its branches and recoveries, the newest revision any of its branches has published, written to disk
and copied to each replica, and what its live guests hold. A replica that has reported nothing to
the owner has no revision. A branch counts in the unit that holds its state. While a partition count
changes, that is the key's former unit until its new unit has claimed it, and both units from there
until the former one has forgotten it.

The owner counts, so a unit's record is as large for one branch as for all of them, and each unit's
record is a frame of its own. The metric lines grow with the units, so they take as many records as
they need: each holds at most half of the class's payload limit, or a single line that is longer. A
processor with any number of branches and units has a description.

A node refuses a processor that its schedule does not have, or of which it executes no unit, with
the typed refusal of every remote control operation, as the only record of its stream, and the
command fails. The asking node takes a unit from the owner its own schedule names, because a unit's
former owner can still report it while the unit moves. A node that executes other units of the
processor, and has not applied the schedule that gives it one more, leaves that unit out. The unit
then keeps its scheduled lifetimes and counts nothing. An owner that is gone, or whose stream breaks
off, fails the command, as an owner of any other kind's metrics does. The operation has no deadline
of its own, so a busy owner costs time. It makes no save, has none offered or written, and takes no
ownership.

## State Change Runs

A statement that changes the rows of a state table reaches every node that runs a unit of its graph
node. [Changing State](./state-inspection.md#changing-state) describes the statement. The node that
serves it, the coordinator, asks the owner of each unit for a **run**: the change of the branches the
request names in one unit, until they are done or the unit leaves the node. Three exchanges carry a
run, and no request stays open while the owner works.

1. **Start.** `start_state_change` is a typed request of the Commands class. It carries the run's
   coordination identity, the unit, the branches to visit and the change: the domain, the graph
   node, the table, the operation, for an update with its `SET` list as structured assignments in
   their written order, the condition as a structured `Expression`, the committed revision in which
   the coordinator last read the unit's owner, the fingerprint of the definition the statement was
   planned for, and the partition epoch. The owner answers as soon as it has the run
   and asks no other node before that, so a start waits for no other
   [command](#traffic-and-resource-isolation). A request delivered twice finds the run it started.
   A statement whose request no node could carry is refused before it changes anything.
2. **End.** The coordinator asks for the run's end through the [drain exchange](#drain-exchange). The
   answer carries the counts, the branches on which something went wrong, and why the run ended: it
   finished, it was stopped, the unit moved, the node is turning off, the target changed, or the node
   refused it with a typed operation failure. A run whose unit moved names the committed revision that
   moved it and the last branch it did, and the next owner's run begins behind that branch. A unit
   that left the node and came back while the run was at it moved too. So does a run on a node that
   turns off: the next one begins behind the last branch it did, once the node is back or another one
   runs the unit.
3. **Stop and release.** `state_change_run_step` uses the cancellation subquota of the Management
   class, so command traffic cannot hold it back. A stopped run finishes the branches it is changing
   and begins no other. A release lets the owner forget the run.

The owner keeps the end of a run until its coordinator releases it or the coordinator's process has
ended. A process issues the sequences of its identities in ascending order and none of them twice.
A start that arrives after its run was stopped or released therefore starts nothing and is answered
as overtaken, and a coordinator that still wants the run asks under a new identity.

A run lives as long as the owner's process, not as long as a connection: a question that was
outstanding on a lost connection moves to the next one and finds the same run. When the owner's
process ends without telling how far its run came, what the run changed is unknown, and the
coordinator starts the unit's part again on the node that runs the unit next. A node that is turned
off tells it first: once its units have moved or are saved, it ends every run that waits for a unit
and waits, within its shutdown timeout, until each coordinator that is live has released its runs
([Moving The Node's Units](./shutdown.md#moving-the-nodes-units)). From then on it answers a start
that it is turning off and begins nothing, so the coordinator goes on where the part stood.

How far a run came counts only as long as the unit's state went the same way. The coordinator
follows both through the committed schedules. The state stays with the unit while the node that ran
it last runs it, and goes along with a planned move, whose completed ownership transition names that
node as its source. Any other takeover starts from the copy another node had, which may be older
than the run. The coordinator then takes nothing over from the runs before it and starts the unit's
part again, and a run still under way on the former owner is lost to it.

None of the three exchanges has a timer. A wait ends with an answer, with the liveness of the peer,
with a schedule that has another node run the unit, or with the end of the statement. After the end
of the statement the coordinator waits only for the runs it can still reach: a wait for the end of a
stopped run also ends once the coordinator's own [health probes](#judging-a-run-lost) of the owner's
run fail.

While a parametrizer moves between partition counts, a run visits one of two sets of branches:

- **The keys the unit holds outside their partition**, the next page in key order within the range
  the condition selects, of at most 1,024 keys and within the visit byte bound. The run ends with a
  visit: the unit, the start of the unit's part in the transition, and for each key its key
  position, fingerprint, and whether the unit settled it or had given it away before. The largest
  visit fits one frame of the drain exchange.
- **The keys the current count places in the unit**, in one range of branch-key positions. The
  request carries the visits of that range that concern the unit, at most 1,024 keys within the
  visit byte bound, or the visits of a single key that more units held.

A run over the keys of the unit's own partition [has the branch tables
confirmed](./data-plane-concurrency.md#state-changes) that name them, and its end says so: whether
the owner of the unit's partition confirmed its table or the owners of all partitions of the change
did, and the name of the unit's task that asked them, a UUID that no other task has. The coordinator
hands both on with the start of the next run in the same unit, whichever node runs it by then. That
run goes by them if the same task still runs the unit, and has the tables confirmed anew otherwise.

Cursors and visited-key positions carry branch-key positions between nodes as state-table reads do
(sensitive key values remain sensitive and never appear in logs or errors), failed branches cross as
fingerprints alone, and no value of a row crosses at all.
