# Licensing Architecture

A Nervix cluster can run all base features without a license. A license can enable optional
capabilities. When a cluster activates, the licensing service sends a signed decision, and the
cluster commits it before the decision changes what the cluster may do. Each node then publishes
the policy it derived from that committed decision.

[Licensing](licensing.md) explains what a license adds and how to use one. [Cluster
Licensing](node-settings.md#cluster-licensing) owns the statements, settings and their results.
[Shared Licensing Protocol](licensing-protocol.md) owns the signed documents and verification
rules. This chapter owns how Nervix installs, publishes and enforces the resulting policy through
failover, restart and restore.

## Cluster Identity

The first successful bootstrap commits a permanent `cluster_uid`, an ML-DSA-65 key pair and
the initial free licensing record together. Other bootstrap attempts adopt the committed identity.
The operator's cluster name, membership and licensing identity are separate facts. Every replica
retains the identity and can sign a licensing request when it leads. The cluster key
generation, pending rotation and retired keys have their own committed state. Rotation changes
the key the service recognizes while preserving the cluster UUID, activation and ephemeral expiry.

`DESCRIBE CLUSTER` displays the public identity, key identifier and generation. Backups expose the
source UUID as archive inspection metadata. A restore uses the destination's own identity and
licensing record, including when the destination is a fresh cluster. Recovering a licensed
installation uses a service administrator's transfer followed by activation by the destination.
[Backup And Restore Architecture](backup-and-restore-architecture.md) owns the archive boundary.

## Trust And Service Protocol

The cluster talks to the compiled service origin over HTTPS. Its transport takes the node's
[outward TLS policy](cryptography.md#outward-tls-policy) through the shared HTTP client builder.
The cluster signs operation-specific requests with its cluster key using fresh challenges. The
service verifies the caller and the request's binding, and handles retries by request identity.
The activation credential is used for creation. Durable operation records and operator output
retain its public identifier only.

The cluster verifies the service's ML-DSA-65 signed documents using its embedded root bundle and
the root-authorized working keys. Two distinct roots authorize or revoke a working key or
authorize the next root epoch. Each signing window is checked against the decision's issue
time. The service publishes the documents a cluster needs to extend its trust from the bundle
it already has. A revoked working key cannot authorize a new decision. An already committed
decision remains verifiable with a revocation observation and prompts a refresh. The service,
Nervix and the test service share `nervix-licensing-protocol` and its `nervix-crypto` boundary.

## Consensus And Licensing Time

The licensing record holds committed licensing time and signed trust documents. Its mode is
free, activated or released. An activated record holds the activation binding, the original
signed decision bytes and the transition records. A released record retains enough of the
activation and its signed state to finish returning it to the service. Mode describes the
record. Policy describes what the cluster can do at that record's time.

- The coordinator verifies a response before proposing it. Apply verifies signatures, trust,
  activation binding, key generation, revision and timing against the committed record.
  Verified trust may commit even when the accompanying decision is refused.
- State load and snapshot installation rebuild verification from the original signed bytes.
  Structural corruption refuses recovery. A structurally valid decision that fails
  verification yields a degraded policy, reports the reason and prompts a refresh.
- Commands carry the observations that advance licensing time. It is a committed UTC coordinate
  that can only move forward. The leader observes the clock and proposes deadline ticks outside
  the state machine, independently of requests to the service. Apply, load and snapshot install
  use the recorded values. Outages and leadership changes preserve the signed deadlines.

When a deadline passes while the leader cannot write, the next confirmation from a majority of
nodes wakes its proposal. A new leader reads the latest committed licensing record and handles any
deadline that is still due. Reclaiming log space wakes a proposal held back by a full log.

The leader catches up with its predecessors' committed work before a licensing operation decides
from the record. A pending operation may then resume from its committed state. Requests use
stable operation identities so the cluster can recover a reply after the service acted and the
original leader left. [Control Plane](control-plane.md#licensing-notification-coordination)
owns request coordination and leadership fencing.

## Policy Publication And Enforcement

Each node derives a `LicensingPolicy` from a single committed cut of the identity, licensing
record and its verification. Consumers read that publication for every licensed permission.
Capability owners ask for the typed verdict, which can permit a capability now, keep it
permitted until a committed grace deadline, or disable it. Granting permissions from service
responses, diagnostic output or another policy cache would give local work a different basis
from the committed cluster policy.

The embedded free policy disables every optional capability. It carries no quota or gate for
base features such as joining a node, creating a domain, taking a backup or restoring data.
`licensing.dummy` is an observation that exercises verified licensing. The catalog also defines
`storage.encryption`, its four independent external key provider add-ons
(`storage.encryption.vault`, `storage.encryption.aws_kms`, `storage.encryption.google_kms` and
`storage.encryption.azure_key_vault`), `audit.log` and `audit.log.streaming`, and their capability
removal behavior. The capability owner is responsible for enforcing the policy verdict wherever it
adds a licensed use.

A use of storage encryption reads one combined verdict, `LicensingPolicy::storage_encryption`,
from one published cut rather than combining separate capability reads that could come from two
cuts. The use names the kind of key provider each of its keys needs: a read the provider that
protected the state it opens, which may be a historical one no longer selected, a write the
provider selected now, an update both, and every use the provider of the metadata secret. The
verdict needs `storage.encryption` and the add-on of each distinct external provider named, once
however often it is named; the node's local keys need no add-on. It is disabled when one of them
is disabled, permitted until the earliest grace deadline among them when one is permitted under a
removal grace, and enabled otherwise, so it applies the storage encryption removal rules at the
earliest applicable effective deadline: committed grace, a regrant that ends a grace and the firm
expiry of an ephemeral activation all reach it through the capability verdicts it combines. The
verdict makes no licensing network call and supplies no key. No storage owner reads it yet. One
that adds a use checks it before admitting the work, before publishing a result and before each
disclosure, in-flight results, previously opened keys, materialized copies and continuations
included. Once the verdict is disabled, the owner refuses encrypted reads in the affected scope;
whether that scope's new work fails or continues only with explicitly tagged plaintext is the
scope's own declared choice, never a fallback. An update still needs access to any previous value
it reads. A provider outage, throttle, denial, invalid material, expired credential or failed
integrity check never selects plaintext, unrelated scopes keep operating, and no renewal rewrites
stored data.

A use of audit logging reads one combined verdict, `LicensingPolicy::audit_log` (and
`PolicyHandle::audit_log`), from one published cut rather than combining separate capability reads
that could come from two cuts. `AuditLogUse::Collection` covers collecting audit events and
directly reading retained audit history and requires `audit.log` alone; `AuditLogUse::Streaming`
covers external delivery and requires both `audit.log` and `audit.log.streaming` at once. An
`audit.log.streaming` grant listed on its own authorizes no export even while `DESCRIBE LICENSE`
reports that listed grant as `enabled`. When either required capability is disabled, the effective
verdict is disabled; when one or both are permitted only under removal grace, the effective verdict
ends at the earliest effective deadline; committed grace, regrant, persistent offline freeze on
new uses and firm ephemeral expiry reach it through the capability verdicts it combines. The
verdict makes no licensing network call. No audit owner reads it yet.

### Refresh, Disconnection And Release

A free cluster makes no licensing requests, including after restart. The activated leader
refreshes on the decision's schedule and holds an authenticated event stream. Its initial
`sync` and later hints tell the coordinator what to reconcile. Reconnect and polling recover
from missed hints or a quiet stream. Every permission change still follows the signed decision
and consensus path. Connectivity is observed separately from the activation and license
validity.

The notification stream waits for the leader to catch up before it asks the service for events.
The committed activation and leadership determine which stream can run. A failed service
connection keeps its reconnect backoff.

A late refresh becomes overdue at the committed deadline. A persistent activation that exhausts
its offline allowance freezes under the last verified decision, allowing existing uses and
limiting new uses of capabilities. Base features remain available. A successful current refresh
can lift the freeze. An ended term or a signed non-active decision targets the free policy with
any applicable grace. `RELEASE LICENSE` records that target locally and returns after the
commit. The leader finishes service-side release separately. Activation slots, term and
service-side administration are owned by the licensing service.

### Grace And Ephemeral Expiry

A reduction or removal affecting existing uses starts a transition at committed receipt, or
at the recorded time of a local term-end or release transition. The previous entitlement, target,
start and deadline travel with the record. An acknowledged transition keeps its identity under
later refreshes or leadership changes. A signed service acknowledgement or administrator
extension is the authority for moving a deadline later. The signed offline deadline bounds an
unacknowledged grant. A decision that enables the capability again ends its grace. The current
catalog has capability removal grace for `storage.encryption`, each of its four external key
providers, `audit.log` and `audit.log.streaming`, and no capability usage quota to reduce.
Capabilities one decision removes share one transition and deadline; another decision's removal
starts a transition of its own, so each capability keeps the deadline its own removal set.

An ephemeral activation has a firm expiry from its activation binding. At that committed
instant, the stop gate closes and all capabilities end, including grants under grace. The
leader starts ordinary graceful domain stops, with forced completion at the fixed deadline
60 seconds after expiry in committed licensing time. The gate refuses attempts to run a
domain, including `START` and `RESTORE ... RESUME`. Plain `RESTORE` remains available and
leaves restored domains stopped. If the gate closes during a resuming restore, its report names
the domains left stopped by licensing. A new activation opens the gate. Each stopped domain
still needs an explicit `START`. [Control Plane](control-plane.md#stopping-a-domain) owns the stop
operation, and [Backup And Restore](backup-and-restore.md#restoring) owns the restore clause.

An incomplete stop is retried when the cluster can take its next step. The leader waits for
consensus after a refused write, a committed update when another operation holds the domain,
or a node's return or application progress after the stop request commits. A failed local
installation uses the node's [runtime recovery interval](node-settings.md#control-plane-and-session-capabilities)
until it can publish progress. Time spent waiting counts toward the same 60-second window.

## Operator Surfaces

| Statement | Authority and effect |
| --- | --- |
| `ACTIVATE LICENSE {PERSISTENT\|EPHEMERAL} WITH KEY '…'` | The leader commits an activation and its verified initial decision. |
| `REFRESH LICENSE` | The leader obtains a current decision and commits what verifies against the current activation. |
| `RELEASE LICENSE` | The leader commits release locally and completes its service-side work asynchronously. |
| `ROTATE LICENSE CLUSTER KEY` | The leader durably stages and completes a new key generation and the service binding. |
| `DESCRIBE LICENSE` | Any node reads its published licensing policy and returns the typed cluster-license inspection result. |

`DESCRIBE LICENSE` presents `summary`, `capabilities` and `transitions` from one policy
revision. Text and structured clients render the same typed facts. [State
Inspection](state-inspection.md) owns the envelope and [Cluster
Licensing](node-settings.md#cluster-licensing) owns the columns. The stop has a separate cause
and enforced work report in `DESCRIBE DOMAIN`.

[Licensing Metrics](metrics-and-observability.md#licensing-metrics) distinguish published
policy and deadline gauges from leader-local request and stream metrics. [Licensing Transition
Warnings](errors-and-diagnostics.md#licensing-transition-warnings) and the [client session
notices](client-session-protocol.md#what-a-session-is-told) cover asynchronous operator feedback.
Logs, inspection and metric labels use public identifiers and typed reasons. Credentials,
private keys and retained signed request bodies stay inside their owning boundaries.

## Test Service And Qualification

The in-repository `nervix-licensing-test-service` drives public cluster scenarios with signed
decisions under separate roots, controlled time and scripted responses. Only Nervix test builds
can select its origin and roots. One- and three-node scenarios exercise activation and refresh,
decision verification and recovery, expiry, notifications, rotation, release, transitions and
inspection. Protocol properties and cross-build signature vectors cover the shared document
surface. The service has its own PostgreSQL-backed scenarios and FIPS configuration checks.

The [production licensing smoke test](licensing-protocol.md#production-smoke-test) uses the live
service and checks the production trust path on one- and three-node clusters. Its `licensing-smoke`
lane is in the [release evidence inventory](developing-nervix.md#ci-labels). Standard Nervix
scenarios use the in-repository service and can run without credentials to the private service
repository or its image.
