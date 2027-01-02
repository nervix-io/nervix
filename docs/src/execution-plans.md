# Execution Plans

*Plexus, the Nervix graph definition language.*

An execution plan is the in-memory boundary between a committed domain schedule and the tasks
that run it. Plexus becomes a semantic Model, registry validation establishes its contracts, and
scheduling commits the graph and, [in records of their own](./consensus-storage-and-replication.md#domain-schedule-records),
the placement of its units. The decision layer then converts both into one complete typed execution
revision. The runtime binds node-local resources and
executes that revision. No production data-plane task reads a semantic Model, a scheduled node's
Model configuration, or the active registry graph.

This chapter follows that boundary through construction, installation, changes, and recovery.
[Control Plane](./control-plane.md) owns schedule publication and transaction quiescence;
[Data Plane](./data-plane.md) owns record movement and state. The chapters linked below own the
detailed contracts of their respective engines and integrations.

## Ownership And Persistence

| Layer | Owns | Passes to the next layer |
| --- | --- | --- |
| Driver-free connector declarations | Client settings and delegated driver properties, emitter property names and closed value mappings | Shared declarations used by the language, Models and registry to check connector configuration |
| Language and vocabulary | Structured semantic Models, typed names, parametrizations, resource versions, schedules, and state identities | A Model whose expressions are structured rather than executable text |
| Registry and decisions | Reference, type, sensitivity, capability, branch, and placement validation; pure schedule classification; construction of typed node and domain plans | A complete execution revision and a typed change decision |
| Control plane | Committing models, domain state and schedules through consensus; ordering activation, quiescence, ownership handoff, and local installation | The committed schedule and domain state to the planner; the resulting revision to the runtime |
| Engines and infrastructure | VM lowering and compilation, schema and codec engines, connector contracts, resource storage, WASM preparation, and state storage | Prepared programs or local resources when the runtime binds a plan |
| Data plane | Binding a revision to local capabilities, publishing routing state, starting and refreshing tasks, branch-local execution, and ACK tracking | Arrow batches and external ingestor or emitter operations |

Models, domain lifecycle, and schedules are strongly persisted control-plane state. Execution
revisions and their compiled programs are reconstructed in memory from the committed schedule;
they are never persisted as a second graph definition. Selected node state has its own snapshot,
replication, or checkpoint contract. In-flight batches, payload attempts, ACK guards, tokens,
and maps remain volatile. [Typed States And Validation Boundaries](./typed-states.md) explains why
absence, identity, and conversion failures are decided at their owning boundary.

## From A Schedule To One Revision

The application reads a coherent committed cluster state. Its planning boundary compares the
new cluster schedule with the last schedule successfully applied on this node. For every domain
in the desired schedule, it builds a complete `ExecutionRevision` before asking the runtime to
apply anything. The revision holds:

- the domain, the committed runtime revision that carries the schedule, and one source digest
  derived from the scheduled domain's execution configuration, placement and state contracts, and
  from the committed Models its units are owned under;
- typed nodes with identity, schema fingerprint, resolved parametrization, gate relays, and
  unit-keyed placement, ownership transitions, and applicable state generations;
- activation, resource, entrypoint, emitter, processor, and message-error plans from that same
  schedule; and
- the fingerprints of the domain's Models as owners execute them, whole and of each node's
  definition, from which the fingerprints of each unit's ownership are computed.

The placement of each scheduled node maps its `Unit` identities, `Single`, `Partition(p)` or
`Instance(i)`, to where they run. Planning takes the Models and that placement as two separate
inputs, so a plan sees nothing of a unit but where it is now. The unit carries its primary, assigned
nodes, ownership transition, and WASM guest generations. The revision and planned resource assignments preserve those unit keys, and schedule
reassignments name the node and unit together. Relays, processors and generators parametrized by a
parametrizer of several partitions emit one `Partition` unit per partition. An instance-capable
ingestor emits one `Instance` unit per resolved intake index; other nodes emit one `Single` unit.

Processor specifications share the logical node's compiled VM, inference and WASM artifacts.
Published task plans are keyed by `NodeUnitRef` and carry that unit's WASM generations and reset.
A changed unit lifetime replaces its publication while retaining reusable compiled artifacts.
A cluster node prepares these artifacts once for each definition of a processor. A unit that has a
plan of the same definition keeps its artifacts. While a change replaces the processor's units one
at a time, the cluster node has plans of two definitions. A unit without a plan of its new
definition takes the artifacts of the first plan, in the order of the units, that has it.
Processor, generator and placement-task ownership is unit-qualified, so an assignment delta ends
only lost units and preserves unchanged sibling supervisors, checkpoint writers and replica polls.

Placement decisions classify direct hops by the correspondence of their execution units.
Effective hard policies form groups of exact `NodeUnitRef` bonds: identity maps matching indices,
and fiber maps each producer to its declared recipient. Domain-wide and corridor rules use the
same precedence and validation before a schedule exists. The execution revision consumes the
resulting unit groups; it does not reinterpret placement Models.

Ingestor entrypoints are keyed by `NodeUnitRef`. Planning lowers the common input declaration and
routes once, then binds each unit's identity and Kafka primary into its start plan. Validation
requires the complete declared unit set before a plan can run. The runtime registers ingestors,
quiesce controls, ACK roots, readiness and status under `DomainNodeUnitRef`; `AlreadyRunning` names
that exact unit. Each ingestor owns its route runtimes and `BranchLru`/`BranchAggregated` placements.
Schedule application stops lost units, rebinds retained state originators and starts gained units
without rebuilding unaffected sibling intake tasks. A changed ingestor unit set is one layout
transition: each preceding unit contributes one persisted frozen cut. The coordinator retains
its checkpoint descriptors and asks the source to project those exact bytes for each target,
without checkpointing the full source again. Every target primary and replica receives prepared
state before publication. Installation stops and joins the preceding intake
layout before activating those cuts, including units retained on the same node. Kafka assignments
are dealt for the target count in the same committed schedule. Offset joins retain the newest
canonical start, prefer the actual preceding owner's progress over a pending seed, and retain
seeds for an instance that had not initialized. Metric series retain their complete origin labels
and values, with one checkpoint owner for each historical instance.

The committed runtime revision is absent for a schedule planned ahead of its commit, and is no part
of the source digest, because a later revision can leave a domain as it is. Application installs it
with every relay's owner table, where a [delivery to that
owner](interconnect.md#cancellation-and-branch-changes) takes it from. A domain that still answers a
hostname it gave up names the revision that took the hostname, because its relays already have the
owners of that revision.

The source digest identifies which schedule produced the installed revision, and the committed
Models its units are owned under. The two come apart only in a domain that still answers a hostname
it gave up ([Hostnames That Pass Between Domains](#hostnames-that-pass-between-domains)). A planned
change also carries its predecessor digest, so an incremental application is attempted only when the
currently installed revision is the predecessor it was planned against. Application plans each
domain's change from the schedule that domain's execution runs ([Installation And
Publication](#installation-and-publication)), and schedule application installs every domain
execution a node runs, so the two match. The ownership fingerprints
have a separate purpose: the preparation of a unit's forced recovery must be planned against the
exact committed Models and the unit's exact record, and its activation must find the unit's record
and its node's definition exactly as the recovery committed them. A planned move needs neither: the
reads of its recorded begin and switch fence it, and a copy activates only through the switch its
move's identity names. Planning does not substitute the source digest for either.

Entity labels remain in the authoritative Model index and committed schedule. Execution planning
projects configuration without labels before constructing typed plans or computing source, ownership
and schema/state fingerprints. The window model digest uses the same distinction. Changing only
metadata therefore preserves every execution and state identity. The state fingerprint of a window
leaves out its error arms as well, the processor's own and each route's: they decide what becomes of
an error and give no retained row its meaning, so changing them preserves the window's state too. No
record path reads labels or reconstructs them from a Model. [Entity Labels](entity-labels.md) owns
their validation, transaction and inspection contract. Resolved parametrization owns a metadata-free
key schema definition. Client endpoint contracts render only the ingestor's execution configuration,
input schema definition and resolved branch-key schema, so metadata never changes producer
attachment identity on a later configuration update.

Registry validation rejects invalid candidate Models before they become an active graph.
Execution-revision construction resolves references and lowers the remaining schedule-specific
contracts before local installation. A missing relay, schema, codec, branch, ingestor, client, or
error destination fails at that planning boundary with the owning node or route identified. The
runtime never repairs a missing decision with a Model lookup or an implicit default. Only a
committed schedule supplies the placement and state authority used for installed execution.

The WebSockets connection plan carries a validated `WebsocketsUpgradeHeaders` collection beside
its resolved client and planned signaling protocol. Validation and planning both preserve a typed
refusal if literal fields violate HTTP bounds or protocol-owned names. Runtime composition passes
the validated collection directly to the connector; it does not read or reinterpret the ingestor
Model. Registry admission and parameter transitions check the canonical collection against committed
header caps. Plan conversion retains physical representation bounds without imposing fixed
defaults on an already admitted model.

Domain activation plans every declared signaling protocol: its wire format with the resource version
it pins, its ordered steps, the matchers that end it, when received data becomes payload, and its
parsed time limit. A connection's plan shares the one its client names, so no later stage looks a
protocol up by name or reads its `TIMEOUT` again, and a client that names a protocol the revision
does not hold fails planning. A full build compiles every planned protocol and the domain shares the
result. A protocol declared since is compiled by the start whose plan carries it: creating or
dropping a protocol in a running domain is a dynamic change, which installs nothing, and an entity
swap starts the connection from its new revision alone. The leader's
[content checks](./resource-versions.md#selection-and-validation) bind a protobuf protocol to its
pinned version before the commit, so neither compiles content that was not proven.

Process startup has no earlier path: a node plans no revision until it has caught up with a
majority and built the registry view of the admitted state, so its first revision comes from the
same committed schedule, placement and ownership authority as every later one. The installation
publishes that view before it plans the revision from the same state. The cluster-state listener
and local WASM-reset application both use the same schedule-to-revision planning boundary.

### Typed contents

| Revision part | Decision made before installation | Node-local binding or execution |
| --- | --- | --- |
| Domain activation | Compiled schemas; wire formats and codecs; relay schema, parametrized branch retention with its TTL, its parametrizer's `MAX BRANCHES` total and the partition layout each unit takes its share by, capacity, and materialized-state presence; signaling protocols with their parsed time limits; VHOST, endpoint, and signaling references | Load pinned descriptors, compile codecs and signaling protocols, install the scheduled parametrizer partition registries and their table views, then start relay services and endpoint routes |
| Entrypoints | Ingestor connector, client, signaling protocol, codec, ACK and quiesce contracts; ordered routes, filters, parametrization, and reingestor input edges | Bind VM programs and connector resources; open ingestors and attach relay consumers only after preparation succeeds |
| Processor specifications | Node topology, exact parametrization, ordered outputs, materialized dependencies, and schedule residue that affects a revision | Bind prepared VM, window, inferencer, and WASM artifacts into a published processor plan; instantiate one task per branch |
| Resources | Pinned lookup file and codec, UDF program, generator source and ordered routes, WASM module file and scheduled assignment | Load the named local version, build lookup indexes, prepare modules, and start branch-local generator or processor work |
| Emitters | Typed emitter and optional connector client or codec, ordered source relays and predicates, construction, request, ordering and envelope expressions, flush, batching, ACK, and whether its error arms read rows | Resolve local mounts and schemas, bind programs, register local or remote consumers, and open the emitter |
| Message errors | Every list of error arms in order, with the source and optional partial-output schemas its programs read, each arm's class and lowered `WHERE`, and each `SEND TO`'s target relay and branch, route flush contract and ordered `SET` program | Bind once for the installed revision; offer each failed record to its list, using the record's captured state |

Expression lowering settles a conversion's result type against the declared field of the
candidate graph when the expression omits its type argument. Validation and plan binding use the
same rule, including for branch keys, window results, materialized defaults and error outputs.
Changing a declaration validates and prepares the affected conversions before publication.

Inherited entrypoint routes carry a typed projection of the source's committed external set,
parametrizer layout and epoch, together with the declared immutable partition metadata field.
Binding prepares that projection once. Record admission reads the transport coordinate and
constructs its origin witness; it never evaluates an expression to choose the inherited partition.
Per-partition reader assignments use the same committed inverse grouping as placement. An awaiting
topology has no execution units, and a topology update swaps the affected entities without
rebuilding the domain.

Emitter key plans retain the admitted `STRING` or `BYTES` expression constraint and the source's
resolved parametrization. Binding preserves the exact inferred type and branch sensitivity;
execution encodes only a string key's UTF-8 bytes. `PARTITION FROM BRANCH` retains the source
partition rule separately from the external key, so a connector applies the source ordinal modulo
the broker topic's partition count without deriving a key from branch identity. SQS FIFO group
plans always hold an expression. The evaluated key, partition and group remain with the retained
payload through packing and retries.

A deduplicator's, reorderer's or correlator's processor specification binds its named key schema
once during registry validation and lowers its `INHERIT` and ordered `SET` construction into a
typed key plan: the resolved key schema in declaration order (with every field's exact type,
nullability and sensitivity, including nested `ARRAY` and `VEC` combinations) and the compiled key
program, or on a correlator one independent program per side (`left` and `right`, neither able to
read the other side). Node-local binding compiles each key program against the installed input and
key schemas once per revision; data-plane tasks evaluate the compiled key directly and never read
the Model. The schema fingerprint for deduplicator state includes the key schema's field names and
types in declaration order, so renaming a key field or changing its construction changes execution
identity and takes the `ENTITY_PAUSE` or `SCHEMA_CHANGE` path that purges remembered keyspaces
(or, for a reorderer, flushes held rows under their admitting key before installing the new plan),
while label-only edits to the key schema preserve execution identity and retained state.

An inferencer's specification carries its execution mode, one message at a time or batched, which
registry validation derived from the tensor declarations, and its optional state specification.
Every inferencer lowers to one processor template and one branch operation, with or without state.
The state specification records, in the state schema's field order, each field's name and
sensitivity, the model input that reads it, the model output `SAVE` takes its next value from, its
fixed shape and element count and its `INITIALIZE` value, and the static bytes per branch. The
inputs it lists for the VM are the expression bindings only: a `state.<field>` binding is a port of
the state specification and has no program. Node-local binding prepares each inferencer's
shared definition before publishing the processor template, materializing the initial tensors of
one that carries state. Each branch starts with that immutable initial generation and
exclusively owns its successors. Admission runs the model once per admitted batch before
output-route buffering, one message at a time in arrival order or one call per group of equally
shaped messages; native state outputs become the next invocation's inputs without an Arrow round
trip. Route flushes dispatch already-computed output and never run the model. A stateful branch
publishes its native tensor generation after
each admitted batch through the shared periodic branch-state owner. Its placement includes the
schema fingerprint and the typed fingerprint of its resource, pinned version, file and state
declarations. Restore selects the newest snapshot for that exact identity and branch incarnation;
eviction publishes an empty final generation. Node-local binding retains the validated snapshot
footprint and rejects a declaration exceeding the section bound before preparing the `INITIALIZE`
record.

Emitter planning reads the destination's own publishing enum. Broker, MQTT and SQS
alternatives lower into typed vocabulary and parsed policy values. Request-only and unconfirmed-only
entities need no mode-admission recheck. An entity that declares no publishing modes because its
write completes synchronously in process (`PROMETHEUS EXPOSITION`) lowers to
`PrometheusEmitterPlan::Exposition` with `EmitterReopenPolicy::None` explicitly on its start plan
(no client, no codec, and no hidden retry default), and the host accepts `EmitterReopenPolicy::None`
only for such an entity. NATS SUBJECT lowers to a core-write leaf with no
acknowledgement policy, while NATS STREAM lowers to a separate leaf carrying the named stream,
literal publish subject and validated PubAck window. The runtime starts the matching connector
implementation from that leaf; neither implementation selects a publishing mode from a Model.
Composition converts the decided window and timeout to the confirmation the connector uses,
and passes the validated conflict action, commit cadence or OpenTelemetry settings into the
corresponding connector plan. Shared retry and acknowledgement-duration validation borrows the
entity-owned policy. The destination's validated external-name type passes through the plan into
connector configuration without normalization. Iceberg resolves its configured storage client into
the S3, GCS or Azure Blob backend while constructing this plan. The runtime receives that resolved
backend.

NATS ingestors and emitters take the node's executor from their host handle. Both authenticate
through the same options owner; mounted credentials reads use ordinary blocking I/O and
charge their temporary bytes before allocation. A connector creates no independent executor at
startup or reconnect.

The connector's [driver-free declaration](./connector-contract.md#entity-declarations) gives Plexus
the names for option blocks and gives the registry the same client settings and emitter fields to
validate. Planning lowers the validated Model into typed connector inputs. The connector reads its
client settings through its declared keys, and the plan carries any delegated properties for the
driver that owns them.

The registry establishes batching legality and direct-mapping key and type contracts from each
entity's vocabulary declaration before planning. A compile-time assertion ties the leaf's batch
field to that declaration. The specific batch limits come from the validated statement. The
connector's declared name supplies the mapping's diagnostic label and its lower-case field
namespace. Registry validation and the ingestor planner use the same duration checks for broker
acknowledgements, gathering batches and retry pacing. Composition receives those parsed durations
and the window count. RabbitMQ's count keeps its AMQP width through that conversion.

An ingestor plan also carries its typed rate-limit plan: each `RATE LIMIT` clause converted once
into the allowance's quota, within the engine's bounds, its `PAUSE` or `SKIP` behavior, and the
charge a payload pays in it, one unit, a payload fact read directly such as `payload.bytes`, or a
measure lowered into the program the host compiles against the payload facts, metadata and headers
the entity declares. The host reads each clause's behavior directly from the plan: `PAUSE` clauses
size and pause reads before reading from the source, while `SKIP` clauses never size or delay reads
and consume excess payloads as `THROTTLED` errors. A clause
the conversion refuses fails the plan as `EntrypointPlanError::InvalidRateLimit`; `CREATE` and
`ALTER` refuse it before through the same conversion. Binding compiles each measure once per node
with the projection of what the measures read, and every execution unit's allowance starts from
that shared binding.

Connector plans preserve the vocabulary's connector/entity nesting. The ingestor planner emits,
for example, `IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(...))`; the emitter planner
emits `EmitterConnectorPlan::Otel(OtelEmitterPlan::{Logs, Traces, Metrics}(...))`. Each entity has
its own typed leaf plan and concrete implementation. One composition path on each side opens every
leaf's connector, and each leaf's conversion to its connector's own plan asserts the
implementation's declared kind at compile time; see [Implementation declarations and
composition](./connector-contract.md#implementation-declarations-and-composition). OTEL's
private encoder shares transport and encoding without exposing an entity selector in public
configuration. HTTP and WebSockets endpoint plans remain distinct entities while sharing the
host's intake lifetime mechanism. Labels are derived from declarations and retained at plan/start
time, without an allocation per published batch.

A connector plan is made of vocabulary types and checked values only. The ingestor planner and the
emitter start planner depend on the vocabulary and the shared connector contract, never on a
connector crate, and the compiler refuses a decision that names a crate declaring
`nervix::connector(implementation)`. The capabilities they check are the entity declarations the
host reads too, so planning and execution read one family. The server converts each leaf into its
connector's own plan as it opens the unit, and registered Bolero properties hold each conversion to
read back as its declaration. [Plans and the composition
root](./connector-contract.md#plans-and-the-composition-root) owns that boundary.

An HTTP polling leaf carries the validated method, header declarations with literal values or
client-secret keys, and effective response size limit together with its cadence and client reference.
Runtime composition renders the client and its mount once and captures the current HTTP header
caps; the connector takes the node's resolver from its handle. When it opens, it reads each
referenced secret from the client's resolved configuration and checks the complete resolved headers
against those caps before opening a request, retaining sensitivity on secret values. Polling never
reads a configuration Model to recover the method or the policy.

An HTTP request emitter leaf carries the validated method, the path normalized on its client's
origin as its target, and the header declarations with literal values or client-secret keys,
beside its client reference. The emitter plan records whether an emitter publishes `WITHOUT BODY`,
so a delivered bodyless record adds no payload bytes. Runtime composition renders the client and its
mount once and captures the current HTTP header caps; when the connector opens, it reads each
referenced secret from the client's resolved configuration and holds the complete headers to those
caps, retaining sensitivity on secret values. No program is compiled for the request head, and the
emitter never reads a configuration Model to recover it.

An Iceberg plan carries the statement's validated catalog namespace with its table identity.
Local opening uses exactly those namespace levels, independently of the Nervix domain name.
Its commit-size value has already crossed the same positive whole-byte validation boundary as a
batch-size value; plan construction reads its byte count without interpreting another string.
The plan also carries the optional validated `BATCH` row and byte limits unchanged into the
Iceberg connector's plan. The connector owns the Parquet measurement and staged-file
division; the host applies no second Iceberg batching policy.

A Sentry event plan carries the effective platform as a required string. Planning resolves an
omitted `PLATFORM` from the entity's declared default once; composition passes that value into
the connector's plan, beside the project the rendered client's `dsn` names and the client's other
settings. Preparation uses the platform only when the codec omits `platform`. The runtime neither
reads the Sentry Model nor selects its own default.

A Kafka ingestor also takes the node's executor from its handle. Partition inspectors used by
scheduling and the host's partition watch use that same node executor. The connector interprets
the effective native client deadline and admits its synchronous driver calls; the decision layer
neither opens a consumer nor selects a worker backend.

RabbitMQ's typed input keeps its complete acknowledgement policy. A parallel maximum is a
`NonZeroU16` at the vocabulary boundary, so installation cannot truncate AMQP's prefetch field.
Composition converts the policy once into either an automatic consumer or a manual consumer with
its exact prefetch count; the connector receives that resolved transport choice without reading
configuration Models. A delivery either consumer reads waits for its place on the node as every
intake does.

The tables describe distinct decisions in one revision, not independently selectable runtime
configurations. Every node, including one placed elsewhere, is planned from the same domain
schedule. This lets a local owner, its replicas, a remote relay consumer, and a future owner
agree on the same route and state identities.

Expression lowering produces engine-level programs in the decision layer. Node installation
compiles those programs against the exact installed schemas, sensitivity, lookups, and UDFs and
retains the prepared result. Validation may compile an expression earlier to reject an invalid
statement; that validation result is not a persisted executable program. Branch tasks share
their installed processor plan and its prepared artifacts. A newly appearing branch and an
existing branch refreshing between batches take the same published revision. [VM Functions](./vm-functions.md)
owns compilation lifetime, selected-row execution, and VM failure behavior.

## Installation And Publication

Application serializes local installations. It plans each domain's change against the committed
schedule that domain's execution runs, then passes the typed cluster revision, domain lifecycle
state, and clock authorities to the runtime. The runtime first installs the next owner of every
parametrizer partition the revision moves, in all domains whose execution goes on ([Moving a
parametrizer partition](data-plane-concurrency.md#moving-a-parametrizer-partition)). It then applies
the revision one domain after another and records it as applied only after its schedule application
succeeds for every domain. A revision that hands a hostname from one domain to another takes a
second pass before it counts as applied ([Hostnames That Pass Between
Domains](#hostnames-that-pass-between-domains)).
An unsuccessful attempt leaves that revision unapplied, including after a local WASM reset
operation, while a domain the attempt had already brought to the revision runs it. After every
attempt, successful or not, application reads the source digest of each domain execution the
runtime holds and records for that domain the committed schedule that produced it: the planned
revision's schedule, or the one the domain kept. The next attempt, of the same revision or a later
one, therefore plans every domain from the revision it runs, and a later revision reaches a domain
a failed attempt moved forward in place, as it reaches every other domain. A domain without an
execution records nothing and is planned as a domain the node does not run yet. Schedule
application installs every domain execution, so no execution runs a revision it did not install;
an activation request for a planned ownership move only waits for the application that activates
it ([Planned Ownership Handoffs And Failover](control-plane.md#planned-ownership-handoffs-and-failover)).
Should such an execution ever be found, application reports it as a warning and plans the domain
as one the node does not run yet, so its next change replaces the execution
([Incremental Changes And Rebuilds](#incremental-changes-and-rebuilds)). A node starting after a
forced ending — or re-establishing admission within the same process after its previous grant was
revoked — first establishes its committed-state catch-up fence and waits for a matching run-bound
scheduler admission decision after its admission request before publishing a registry view,
installing execution routes, running passive recovery, reporting prepared or ready progress, or
activating ingestors; an earlier owner's local state cannot make it act under an obsolete
assignment. Every publication, installation, and activation step rechecks that its active
admission grant is still committed in consensus, and remote statement entity gates wait until the
returning server has prepared the statement's base `required_revision` before closing relays.

A local installation, and the activation that starts a prepared revision's ingestors, runs to its
end once it has begun. The runtime admission orders both through one turn: a caller waits for the
turn, and the section then runs in a task of the admission's own that holds the turn until the
section ends. The caller only waits for the outcome. Several kinds of caller begin installations:
the background supervisor, a command, and a handler answering another node's request. A caller that
goes away stops waiting and cuts nothing short. That includes a handler the interconnect server
drops when its requester's deadline passes and the requester resets the request, and a task an
enforced stop ends at once. The next installation waits for the turn, so installations stay in
order. A node that stops takes the turn and keeps it: its save does once everything the node runs
rests ([Saving What The Node Holds](shutdown.md#saving-what-the-node-holds)), and terminal teardown
does before it stops the runtime when no save ran. So the runtime
never stops in the middle of an installation and none begins afterwards, even for a caller that
checked the shutdown just before drain support ended. A stopped domain's teardown, once an
installation began it, therefore always ends the domain's tasks, writes its final snapshot and
completes the node's report of the stop. The waits of an application, for the turn and for the
cluster's preparation and readiness, are what its bound and its caller can end.

One background supervisor follows both committed schedule and domain changes. If installation fails
on this node, it reports the complete error chain and retries on the admission loop's half-second
cadence even when neither committed value changes. If this node installed the revision and another
node did not, the supervisor starts no attempt until the other node's progress lets one succeed
([Waiting for another node's part](./command-completion.md#waiting-for-another-nodes-part)). A new
schedule or domain update wakes it sooner in both cases. A revision whose Models do not build into a
graph has no retry at all: only [the next change](./control-plane.md#the-registry-view) starts
another attempt. Each attempt reads the current coherent state through the same admission and
installation sequence; it does not replay a captured failed revision or issue another configuration
command. Successful installation waits for the next committed update without periodic application.
The callback retains its local parameter-notice observation across awaits and announces each
installed revision once, after successful application. Shutdown ends a pending retry wait.

Forced-recovery preparation subscribes to domain installation before checking for its execution,
and takes the runtime's application sequence while selecting that execution. This waits for a
startup installation whose lifecycle is already visible but whose graph is still being built.
The same preparation deadline bounds the wait. A completed installation must match the unit's
requested ownership fingerprint; the sequence is released before transferring checkpoints or
restoring guests.

A full running build binds the domain clock, pinned resources, codecs, relay boundaries, state
placements, processor and error plans, connectors, and node tasks from the revision. Its
`DomainExecution` retains the revision and node-local task ownership. The domain routing snapshot
holds the coherent relay services, schemas, parametrizations, materialized-state ownership,
lookups, UDFs, codecs, signaling protocols, and processor plans that record and batch paths need.
Lifecycle code stages changes privately and replaces the published snapshot with one pointer
operation. A reader sees one complete routing snapshot; long-lived tasks cache its handle and
refresh their typed plan identity between batches. The endpoint routing index and other lifecycle
resources are installed at their own cutover points under the application sequence. This is a
node-local publication guarantee, not a distributed atomic transaction across cluster nodes.

Processor binding uses the caller's node identity that selected its input units, or the caller's
unplaced execution context. A scheduled standalone runtime supplies its node identity even when
it has no dispatcher. Binding does not derive that identity again from transport availability.

The routing snapshot also retains each materialized relay's installed-state publication and the
domain's relay-state epoch. Assignments are registered before these handles are staged; a missing
required publication is an installation invariant failure. A materialized origination capability
moves once into its branch runtime or scheduled relay-state task. That task owns the
mutable selections, while dependency readers, generators and captures retain immutable row views.
Lazy branch installation binds every materialized relay independently within an unchanged routing
epoch; having installed one relay does not suppress another. Eviction withdraws the branch's
materialized record before releasing its writer. Read and replica-installation capabilities remain
independently retainable.

A stopped domain uses a passive build from the same activation and resource decisions. It keeps
schemas, codecs, relay descriptions, materialized-state identities, lookups, bound error arms,
and endpoint definitions available for inspection and recovery, while routing is marked passive
and its graph intake and node execution tasks do not run. Configured server listeners remain
bound on every live node regardless of domain status, leadership, or placement; a stopped domain
does not admit its graph's traffic. Resuming or changing the domain start version builds the
appropriate running revision rather than treating passive state as an active task graph.

Schedule planning assigns endpoint and Syslog ingestors from live voter membership, independently
of the eligible placement set. A cordoned restore coordinator therefore still serves its local
endpoint intake after `RESUME`, while placed relays and processors execute on eligible nodes.
Removing a voter recomputes listener assignments from the remaining live voters before publication.

WASM ownership preparation follows the installed revision's execution mode. A passive revision
retains and transfers the validated checkpoint inventory without instantiating guests or reading
its stopped clock. Guest restoration is deferred until `START` installs a running revision.

Endpoint activation preserves `EndpointKind`: HTTP has no signaling data, while WebSockets carries
its optional signaling reference. Installation resolves only that variant's reference into its
compiled protocol. Published routes retain that same kind and prepared protocol; the endpoint-type
projection used by request dispatch and ingestor capabilities derives from the kind.

A pass ends with one publication of the node's immutable intake table. It holds the host-and-path
definitions that every running domain declares in the installed revision, whether the revision
rebuilt the domain, changed it in place or left it alone. A request therefore never finds one
domain's routes of this revision beside another domain's routes of the revision before, and a
dropped endpoint leaves the table even when no scheduled unit changed.

A pass that fails ends with a publication as well. It brought some domains to the revision, and
others are *behind*: their executions do not run it yet. One domain can go on failing for a long
time, so the others do not wait for it:

- A domain that runs the revision shows what the revision declares. Its dropped endpoint answers
  `404`, and so does every route of a domain that stops. A stop that is called off shows the
  domain's routes again.
- A domain that is behind keeps the routes it has. One whose rebuild failed runs nothing, so it has
  none.
- A hostname that passes to or from a domain that is behind keeps its whole route set until a pass
  succeeds. When the domain that gave it up no longer runs its ingestors, the paths answer `503`
  until then. They never show some routes of each domain.

Ingestor starts bind prepared intake lifetimes to the same table; ingestor ending and domain
teardown end those lifetimes before withdrawing them. Passive execution keeps endpoint definitions
for inspection but publishes none for request routing. HTTP resolves one route per request and a
WebSocket retains the route and signaling protocol selected at upgrade. The detailed admission and
publication contract remains in [Data-Plane Concurrency](./data-plane-concurrency.md).

The endpoint ingestor plan also lowers request policy once: `NoAck`, or an acknowledged policy
with positive response capacity, physical timeout and retry delay. The decision rejects an
unusable duration, incompatible quiesce policy or missing WebSocket signaling reference. Ingestor
composition creates the intake's window and checks its prepared signaling encoder. Runtime
requests consume that prepared policy and never read configuration Models or parse durations.

[Data-Plane Concurrency](./data-plane-concurrency.md) owns the publication and branch refresh
protocols. [Domain Clock](./domain-clock.md) owns the execution-time capability bound during
installation. [Client Session Protocol](./client-session-protocol.md) owns how a client observes
an installed domain and recovers a command outcome.

An application bounded by its caller's deadline checks elapsed time before polling each wait,
including every later poll of a pending wait. An elapsed deadline therefore takes precedence over
an available installation slot even before the timer driver's next tick. It does not interrupt an
installation or activation already begun; reconciliation continues applying the newest committed
revision. [Backup And Restore Architecture](./backup-and-restore-architecture.md#the-quiesced-cut)
owns a cut's refusal and resumption after its pause commits beyond that deadline.

### Hostnames That Pass Between Domains

A hostname can pass from one domain to another. Say `orders` drops the VHOST of `shop.example.com`
with its endpoints and ingestors, and `billing` starts with a VHOST of the same name. A hostname
belongs to one domain, so `billing` can declare it only once `orders` released it
([Ingestors](./ingestors.md)). These are two changes, but a node can install both at once, for
example when it was cut off for a while and the cluster went on without it. The node goes through
its domains one after another, and
the ingestors of `billing` start only in the activation, after every node prepared the revision. In
between, a request must find every path of `orders` or every path of `billing`, never some of each and
never none. So the node hands the hostname over in four steps.

1. **Plan.** The registry compares the ingestors that answer each hostname on this node with the
   ingestors the revision gives it to. A hostname that the revision takes from one of them and gives
   to another is *held*. The domain that gives it up is then planned from a *held schedule*: the
   revision's own schedule of that domain, plus the ingestors that answer the hostname and the
   definitions they read. Its units are owned as the committed revision says all the same, so a move
   of one of them is checked on this node as on every other.
2. **First pass.** The node installs every domain and publishes its routes once. The held hostname
   keeps the whole route set it had. `billing` is built, but its ingestors do not run yet. The node
   reports the revision as prepared.
3. **Switch.** The activation first starts the ingestors that the held hostname waits for. When all
   of them answer, one publication replaces the hostname's whole route set. The HTTPS listener then
   presents the certificate of the next owner
   ([Resource Versions And Bindings](./resource-versions.md#the-dynamic-tls-refresh)).
4. **Second pass.** The node plans the same revision once more and applies what the held schedule
   kept back. The ingestors of `orders` stop as in any other change: a request they admitted finishes
   in `orders`, and a WebSocket connection opened there closes with the retry code 1013. Nothing
   starts them again, so they write no branch snapshot.

The node counts the revision as applied after the second pass. Until then a domain with a held
schedule has not applied what it kept back, so a `DROP` that waits for its report keeps waiting for
this node.

A hostname that only loses an owner, or only gains one, is not held. When a node installs a release on
its own, the hostname is gone there: every path answers `404` until a later revision gives it to a
domain.

The next owner's listener can be missing from this node in the revision that carries both changes. That
is the usual case for a node that comes back, since the revision was planned while the node counted
as lost. The hostname then stays with its previous owner beyond the activation, and the revision that
places the next owner here switches it. A newer revision that overtakes an installation decides
again from what the node serves at that moment, so the hostname passes to the domain that revision
names, or stays where it is if its owner got it back. If an ingestor of the next owner does not start,
the activation fails, the previous owner keeps answering, and reconciliation tries again.

Both passes can fail on some domain. After a first pass that failed, no hostname switches. After a
second pass that failed, the hostname is with its next owner already, and what the previous owner
kept back is still there. The revision then counts as unfinished for everyone who asks, so each
activation of it takes the pass again before the node reports itself ready.

The previous owner can go on only while the revision leaves everything behind its ingestors in place.
Whatever a revision drops is destroyed with the rows it holds, so a request accepted into a graph that
lost a part would be answered and then lost. A hostname is therefore not held when the revision

- stops, pauses, restarts or removes the domain that gives it up;
- drops a relay, processor or emitter that the ingestor's rows reach, or has it read from elsewhere;
- changes the giving domain in a way that rebuilds it or replaces the ingestor, for example to give up
  one of several hostnames of a VHOST;
- lets two domains exchange hostnames;
- places a unit behind the ingestor nowhere, while that unit ran on another node.

Such a hostname passes whole as well, at the publication that ends the first pass, and its paths
answer `503` until the next owner's ingestors start. It never shows routes of both owners.

A statement can also change the previous owner while a node still answers a hostname for it. The
cluster plans the statement from the committed schedule, which no longer names the ingestors that
answer, and the change may take away what their rows reach. So before a node closes a relay of the
domain for the statement, it ends those ingestors, and what they admitted enters relays that are still
open. They do not start again: the hostname's paths answer `503` until the next owner's ingestors
start. An ownership handoff rewires nothing, and neither does a WASM state reset, so both leave the
hostname with its previous owner.

`RevisionInstallation`, in the crate `nervix-revision-installation`, decides the order of these passes.
The installed revision never falls, and it is admitted again only while a hostname of it waits.
Hostnames may be switched only for the revision that the latest pass prepared them for. A revision
whose latest pass failed is never taken for one the node runs.
[Kani](./kani-proofs.md#the-registered-families) proves this for every sequence of up to four passes
over full-width revisions.

## Incremental Changes And Rebuilds

The decision layer compares the previous and desired schedules while both Model-bearing
schedules are still available there. It translates the result into an `ExecutionDelta` that
contains only typed runtime instructions:

| Change | Runtime application |
| --- | --- |
| Unchanged | Keep the installed tasks and state when the predecessor, lifecycle, and start version still match. |
| Entity labels only | Publish the committed metadata while retaining execution, state, allowances, bindings, connections, buffers and ACK obligations. No pause, force flush, rebuild or relocation is required. |
| Dynamic | Apply the typed capacity, processor, WASM reset, emitter flush, VHOST TLS or retired partition transition update; bind and publish the desired processor and error plans. A retired transition gates nothing and force-flushes nothing: each local unit the schedule keeps ends its claims in its own task, the owner of each parametrizer partition it keeps leaves the transition in place, and each holding unit ends with its placement tasks. |
| Entity swap | Stop the replaced parts upstream first, fence affected input relays, force-flush as required, rebind reassigned placement and selected node tasks, then publish the desired revision and release the gates. A new partition epoch first gives every relay of the parametrizer new boundary services for the new count on the same fan-out. Unaffected nodes and their branch state stay in place. |
| Rebuild | Stop the preceding domain execution and install the complete desired running or passive revision. Domain-wide changes, a domain this node does not run yet, and lifecycle changes can require this path. |

The schedule classifier retains Model-based change-aspect and quiescence decisions in the
registry. The runtime receives typed dynamic values, affected node identities, state purges,
gate relays and the order in which the swap stops the parts it replaces. It does not reclassify
the new schedule.

The Model vocabulary owns a graph node's relay connections in `Model::relay_access`. For each Model
kind it lists each relay that supplies rows, each materialized state read, and each way the node
writes to a relay. A normal route, a route's error arm, a node's own error arm, an emitter's error
arm, and a correlation timeout each count as a write. The vocabulary matches every Model kind and
its relay-bearing clauses exhaustively. Adding a kind, field, or clause requires declaring its
effect on relay access there.

The registry uses these declarations to build the graph it checks for loops and to plan changes
to a running graph. A swap reads them to order stops from upstream to downstream. Model changes
and planned ownership handoffs read them to choose which relays to hold, when each hold closes,
and which cluster nodes must finish deliveries first. A change in the partition count reads the
same record inputs, materialized state reads, and writes to find the graph nodes affected by the
new partition layout. Each planner derives its decision from these declarations.

An alteration holds the input relays of the nodes it affects, except a relay that only those nodes
write into, whichever way they write it. They stop writing once they have drained, and what they
still hold, a record their own error arm sends included, has to reach that relay before the
alteration replaces its reader.

The hold closes its relays upstream first. An affected node empties itself by delivering what it
holds, so a relay closes only once every affected node whose rows reach it has drained. What the node
delivered into a relay counts as that relay's work from then on, on whichever node the relay's owner
runs, until the relay's readers took it, so the phase that drains those readers waits for it. When a node
the alteration leaves alone writes into the same relay as an affected one, the registry orders the
hold in phases, from the schedule the domain runs. Each phase closes the relays that no affected
node still delivers into and drains the nodes that read them, and what those nodes deliver into
closes in a later one. A relay between two such nodes is then held too, even if only affected nodes
write into it, so that the second node can drain in its turn. A domain's graph has no loops, so this
order always exists.

A node the alteration leaves alone can stand in the way too, when it reads one held relay and its rows
reach another. Once the second one is closed it takes nothing more in, so the first one would never
empty. The second one therefore closes in a later phase, once the first has emptied. When neither an
affected node nor such a relay delivers into what the hold closes, the hold closes everything at once.
Either way, the ingestors it suspends drain before any relay closes ([Transaction
Quiescence](transaction-quiescence.md)). When what the hold covers runs on more than one cluster node,
a phase ends only once every one of them has handed on what it held and then found nothing left, since
a node can hand a row on to another after the other found itself drained.

A planned move holds the input relays of the units it moves, except a relay that only moved units
write into, whichever way they write it, when those units, the relay and the moved units that read it
all run on one cluster node. A relay a moved generator samples is always held, because the generator
stops only once it is closed, and so is a relay whose rows a node the move leaves alone carries on
into another held one. The hold follows the same order, narrowed to the units it moves: a held relay
closes in the phase that drains the first moved node that reads it, or in the one that empties it, so
a phase fences a relay only for moved units. The moved ingestors go first when their rows reach a held
relay, or when a moved node that runs on another cluster node can still hold their records. The
order names only nodes the domain runs, since a node the change creates has delivered nothing
([Planned Ownership Handoffs And
Failover](control-plane.md#planned-ownership-handoffs-and-failover)).

While the partition count of an external topic changes, the moved units of one node can wait for
each other. A relay that leads records to such units is then always held, and it empties in a phase
of its own before one of them drains. A moved unit of a materialized relay can hold an ingestor's
records then as well.

The same answer also says what a node does with the acknowledgement of a row it reads. The relay
answers for a row as it hands it to a `DETACHED` node, a terminal node answers for each row itself,
and the rows a pass-through node writes carry the acknowledgement on, apart from a record an error
arm sends. From it the registry decides which cluster nodes can hold a record of the ingestors an
alteration or a planned move suspends, and those nodes are asked to deliver them while the hold waits
for their acknowledgements.

An entity swap stops the parts it replaces upstream first. Every part delivers what it holds before
it ends, with no limit of its own, and the swap holds the input relays of every part it replaces
until it ends, so a part that delivered into a relay the swap already holds would wait for the swap
while the swap waited for it. The registry decides the order with the typed change, from the
schedule the domain runs:

- Before it holds any relay, the swap stops every generator unit it replaces or moves, and every
  ingestor unit it stops whose rows reach a relay it holds, through any number of running nodes and
  in whichever way each writes them on; a read of materialized state carries no rows. A
  node the same change drops counts too, since a node that has not applied the change yet still runs
  it. Each finishes the work in its hands into relays nobody holds yet. An ingestor unit whose rows
  reach no relay the swap holds stops under the swap's hold, so its intake ends no sooner than the
  swap needs.
- Then the swap goes through its relays and the parts it replaces or moves in stages, in the order
  rows flow. A stage holds its relays together and waits for what already entered them. After that
  it stops its parts. A relay belongs to the stage after the last one in which something still
  delivers into it. That is a part an earlier stage stops, and also a node the swap leaves in place,
  which goes on handing on the rows it took from a relay of an earlier stage.
- When the owner of a relay leaves the node with the swap, the stage holds the relay before any
  part of that stage stops so what its parts hold is handed on, including what a part of an earlier
  stage delivered last, while every reader of the relay here still runs. A relay whose partition
  count changes drains its previous parts here in the same way.
- A stage stops the reingestors the swap replaces or moves that read its relays, and the processors
  and emitters among them whose rows can reach a relay the swap holds. Such a part takes the input
  it already received and delivers what it holds, through its routes, through every error arm that
  sends and through a correlator's timeouts, into relays of later stages. Where the error arms of a
  stopped part batch records for a relay whose owner leaves the node, the swap also waits until
  those records are in the relay.
- A processor of a stage empties while it still serves, then hands over its branches and any rows
  waiting there for materialized state. If recovery moves a lost partition holder, a compatible
  local replacement also inherits the queued input that has yet to reach a branch task. This lets
  the swap finish before that input can claim its key from the recovered holder. The previous task
  still drains its branch queues, admitted work and flushes. A relay
  further down can be full because a reader takes nothing from it. When the processors have made no
  progress for as long as an entity gate may take (`ENTITY_GATE_DEADLINE`), and such a relay has let
  nothing through for that long either, the swap fails. Every processor of the stage goes on with
  all it holds, and the next try applies whatever has been committed by then, such as the change
  that repairs that reader. An emitter has the time a domain's drain has to write what it holds to
  its sink. One that needs longer keeps what it holds, and the swap fails.
- Once every stage is done, the swap force-flushes the domain and replaces the rest of what it
  changes. A processor or emitter whose rows reach no held relay ends only now, so its input is
  without a reader no longer than its own replacement takes. The replacement of a processor starts
  last, once nothing else of the swap can fail: it takes over branches that can hold rows, and would
  write them into relays the swap still holds if it had to end again. Only a WASM processor whose
  guest state the change resets starts in its turn, because its running units apply the reset.

A domain's graph has no loops, so this order always exists, and no part the swap stops delivers into
a relay the swap already holds. That matters most when nothing emptied the domain before the swap,
as a planned move or an alteration does: when a node learns that failover took its work although it
still runs, and when a node applies a change again after a try that failed. A row that a processor
holds with `FLUSH EACH 1h` then leaves when the swap stops the processor, and arrives once.

The stages come from the schedule the domain runs and from the change alone. Nodes that change from
the same schedule therefore go through the same stages, also where nothing ends on them. [Data-Plane
Concurrency](data-plane-concurrency.md#the-holds-of-a-schedule-swap) describes why no two nodes that
swap at once wait for each other, what each hold keeps back and how long a swap waits for it.

A part the swap replaces or moves stops under the state identity the new revision gives it, so the
last branch snapshot it writes is the one its replacement reads. An ingestor whose unit layout
changes stops under the identity installed before the swap, since a unit the new layout removes has
none afterwards.

Until the swap installs its routes, a part that stops still follows the graph before it. On a node
that catches up on a change it had missed, a relay's former owner may already run the newer graph
and give a batch back. Such a batch waits for this node's next route only while no stop of the
installation waits for work in hand; otherwise its rows fail ([Cancellation And Branch
Changes](interconnect.md#cancellation-and-branch-changes)).

The force flush of an entity swap covers the domain's full current execution graph, as engaging any
entity gate does ([Transaction Quiescence](transaction-quiescence.md)), on every node that applies
the swap, including a node whose own units the change leaves in place. A failover or forced
recovery that moves a relay off a node that stopped answering is such a swap: once its gates are
quiescent, every node that applies it sends what its routes hold, whatever their `FLUSH EACH`
cadence. When the moved relay is one output of a junction on a node that stays live, a row the
junction's other route holds therefore leaves when that node applies the recovery, before the
route's cadence. The flush sends it once, in its own branch, and loses nothing. When the row's
copy for the moved relay was delivered before its owner stopped answering, a source waiting for
the row's acknowledgement hears that it completed. A copy that the lost owner still held follows
failover's at-least-once rule instead ([Planned Ownership Handoffs And
Failover](control-plane.md#planned-ownership-handoffs-and-failover)). A route's flush is an upper
bound only ([Plexus Overview](plexus-overview.md#statement-catalog)), so this early delivery is the
contract, not a loss.

An entity swap that fails on a node never rebuilds the domain there. The swap records each part of
the running execution it stops, replaces or starts, before the operation that can fail after it.
When a later step fails, a hold that cannot be fenced included, it puts the previous execution
back, last change first, while the entities stay gated, and only then opens every hold it engaged.
Before any task restarts, the node makes the last published routing its binding view. A restarted
source therefore binds the previous relay's services, not the replacement services whose owner
queues the rollback stops:

- a processor unit's previous task starts again from the plan the domain last published, with the
  branches it handed over; a replacement that already took them hands them back first. What the
  task delivered as it stopped stays delivered;
- an emitter, reingestor or generator unit starts again from the previous revision's plan, after
  any replacement that started is stopped; a failed emitter stop keeps its task, with the
  emitter's held records, as it always has;
- an ingestor starts again the units the swap stopped. The swap itself starts no ingestor unit: an
  ingestor is a source, so the units the desired revision places on a node start when the revision
  activates, once every node has prepared it, as after a rebuild. Stopping an ingestor's units
  never fails the swap: an ingestor's own step fails a committed change only while an MQTT
  replacement prepares or retires a broker session, as described below, so its units start again
  when another part of the change fails;
- a relay gets back its previous partition count's services and owners, and a rebound or
  materialized node its previous placement and state tasks;
- every consumer registration a previous task had is restored, and the state identities and relay
  capacities the swap staged are discarded, so the domain keeps what it last published.

When a forced-recovery swap moves a relay unit off a remote owner that is gone, or a planned move's
pre-commit `OwnershipHandoff` hold closed a relay that a stopping part can write into, the swap
arms deferred handoff on that relay before stopping any graph node or engaging stage holds
(`Runtime::begin_swap_handoffs`). Any unadmitted delivery destined for the departed owner or closed
by the planned move's `Producers` gate — whether from a graph node the swap replaces (junction,
reorderer, correlator, other processor, reingestor, or error arm) or from a staying graph node
whose upstream relay would otherwise fill up behind it — is handed over to the relay's services on
this node (`DeferredOwnerDeliveries`) with its acknowledgement share, transit admission, and
held-memory accounting intact, so the producer unblocks immediately and the swap finishes on the
first try without stalling on the move's own hold or waiting for `ENTITY_GATE_DEADLINE` or
`REMOTE_RELAY_TOTAL_TIMEOUT`.

Once the swap publishes the replacement owner routes and releases its holds (and, for a planned
move, once the coordinated `OwnershipHandoff` hold ends across all participants), the relay's
drainer delivers the deferred batches in per-branch FIFO order to the replacement owner (whether
local on this server or remote on a third server), while post-swap producer batches for the same
branch wait outside the relay's gates until the earlier deferred batches have been admitted. Each
deferred batch counts in the relay's transit totals (`RelayTransit`) until admitted by the
replacement owner (or settled on relay drop or teardown), so `STOP` and domain drains wait for it
without the swap's own downstream-progress check mistaking it for a stuck relay.

If a forced-recovery swap fails and rolls back after some deliveries were deferred or some stage
routes were fenced, rollback keeps every deferred batch safely held (never refusing it), parks the
drainer without any timer on route publication, peer return, drop/retirement, or node stop, and
reopens fresh routing generations for any fenced units (`RelayBoundaryServices::reopen_fenced_routes`)
before releasing its holds. The next swap try publishes the replacement owner and drains the held
rows once ([Data-Plane Concurrency](data-plane-concurrency.md#the-holds-of-a-schedule-swap)).

State that only the previous execution reads, a deduplicator keyspace whose key changed or the
state of a relay that is no longer materialized, is deleted only once nothing else of the swap can
fail. Every stored state goes before any state held in memory, so a deletion that fails still finds
the previous execution's state in memory, and a processor unit whose state is deleted starts its
replacement only after the deletion.

What an ingestor's input keeps at its broker is retired on the same terms. When a swap replaces an
MQTT or Pulsar ingestor whose replacement no longer uses the preceding broker session or owned
subscription, it stops the ingestor's units and, while it can still be undone, only prepares a
replacement session at a broker session the preceding input never connected. It retires the
preceding sessions and the owned subscription once nothing else of the swap can fail, before the
revision publishes and the replacement starts. A failed swap therefore starts the previous ingestor
again on what it left at its broker, with what the broker kept for it meanwhile. A retirement an MQTT
replacement instance still owes its shared session is committed cluster state that the Models
write records, not part of any plan or node: whichever node starts the instance next reads it with
the runtime state it applies and retires the session before it first subscribes. A rebuild never
puts the previous execution back, so nothing it owes at a broker fails it: it retires the preceding
sessions and subscriptions best-effort and reports every failure. A broker that does not answer is
then the transient error of the instance
([MQTT session retirement](./connector-contract.md#mqtt-session-retirement)).

The swap then fails. The node keeps the previous revision as the one it applied, records the
failure and its reason in its [application progress](./command-completion.md#application-progress),
and reconciliation applies the committed revision again on its retry cadence. When a failed attempt
had already applied the revision to some domains, those domains run their desired schedule, and
application reports them. Their next change is planned from that schedule: a retry of the same
revision changes nothing there, and a later revision reaches them in place, by the change between
the revision they run and the one it installs, without replacing their execution or cutting the
work it holds. A processor swap waits until the previous task has handed every
branch over: each branch is waited for until it has handed its state over, with no limit of its
own, and no limit covers a whole handover. A plan is complete even for a narrow change, so a retry uses the same desired revision
rather than reconstructing one from live tasks.

The swap sequence fences delivery before stopping an owner, prepares new local placement and
programs, replaces relay owner and remote-consumer edges, and publishes the routing snapshot before
waking materialized-state waiters. An owner that still executes locally across a placement change
keeps its task; a moved owner rebinds only its affected runtime and state placement. A relay
partition that a node keeps owning keeps the batches its branches hold, while its relay-state task
restarts around the rebinding with the originator the new assignment issued, as [Materialized relay
entries](data-plane-concurrency.md#materialized-relay-entries) describes. A reassignment rebinds the
replicated state of every node it names. Rebinding an ingestor's domain offsets hands the unit that
keeps running on them the originator the new binding issues, inside the critical section that
supersedes the one the unit held, so a commit the rebinding overtook is recorded under its
successor. A change that only replaces a replica of those offsets therefore never refuses the unit's
commits, and neither does one that fails afterwards: the restore of the previous placement rebinds
them the same way. A unit the schedule stopped keeps the originator it last held, which every later
binding refuses. An ingestor whose instance layout changes, such as an `INSTANCES` alteration of a
domain-offset Kafka ingestor, retires the placement tasks of every unit it had, those a shrink
removes included, and rebinds every unit it has, those whose owner stays included: the planned
handoff captured each unit's offsets, and only a new binding issues their originator again, so every
unit reads under the new layout with authority over its offsets.

The affected relay gates remain closed through publication. A batch that comes to a closed gate
already has its place. It waits there without a permit and then enters for the consumers the swap
published. A batch that entered before belongs to the consumers it was stored for, and a replacement
on this node reads what the one before it left. The fence therefore waits only for the batches being
stored at that moment, never for a producer that waits for a place and never for another node. A
node that tries a failed swap again while records are still in motion reaches its swap at once.

A forced ownership change additionally identifies the input relays of its reassigned nodes. The swap
installs the next owner and remote-consumer routes of these relays under the closed gates, like any
other route, and ends each route it replaces as one whose node was given up. A delivery along such a
route does not need that node's answer: it settles once this node cannot reach the node either, and
its cancellation goes on in the background. After a planned handoff the former owner still answers,
and the delivery waits for that answer. The routes of an owner that leaves this node with the swap
stay open until its parts have handed on along them what they hold; before the swap stops or holds
anything, it tells each such owner that it leaves, and deliveries then wait for a reader's node this
node has yet to hear from ([Cluster Interconnect](./interconnect.md#cancellation-and-branch-changes)).
A route that does not change keeps its channels, and no sender can open a delivery along a replaced
route, because the gates open only after the swap.

The decision requires an actual execution-owner change: retained recovery metadata on a later
replica-only assignment change ends no route.

Graph installation therefore waits for the admission answer of a former owner that is paused or cut
off only while this node still reaches that owner. Admission reconciliation asks the former owner
again until it answers, membership removes it, or the delivery's admission bound passes,
independently of the entity gate deadline. Other local preparation and drain work retain their own
bounds. Admission that already won keeps its record-ACK obligations. Rows the former owner confirms
it never admitted go to the replacement owner through the published routes. An unconfirmed outcome
fails the obligations and the acknowledged ingestor retries using the replacement channel. Recovery
can replay records already processed, so this is not an exactly-once guarantee. Prepared
forced-recovery checkpoints still activate under the desired placement before its tasks start.
[Cluster Interconnect](./interconnect.md#cancellation-and-branch-changes) owns cancellation and its
uncertainty; [Data-Plane Concurrency](./data-plane-concurrency.md#dispatch-gate-engagement) owns the
gates and the routes they protect.

Dynamic processor revisions reuse unchanged prepared plans, while a changed node gets a new
typed plan identity. [Transaction Quiescence And Impact Inspection](./transaction-quiescence.md)
owns planned versus actual pause scope; [Control Plane](./control-plane.md) owns schedule
publication and relocation.

## Ingestors, Emitters, And Error Routes

An ingestor start uses the scheduled ingestor class, client configuration, codec, ACK boundary,
and bound ordered routes from its entrypoint plan. The registry validates a fixed instance count's
native conversion and execution-unit entry layout before the schedule materializes those units.
A Pulsar plan retains the owned subscription's
required creation position alongside its ownership, and the subscription's required type;
composition passes those typed choices to the connector without inventing a position for a
provisioned cursor. A reingestor binds its source predicates and
incoming-branch materialized dependencies before attaching relay inputs. Initial build, entity
swap, reassignment, memory-pressure resume, and Kafka domain-offset placement all use those
typed contracts. Entrypoint route plans carry either an unparametrized destination or a program that
constructs its key. Each reingestor destination parametrization is validated against every input
relay's parametrization before planning. Branch state remains local to each branch.
Transport headers remain connector-owned and enter a relay only when copied into schema-backed
fields.

An input that owns external session state is retired from its previous typed plan after its ingestor
tasks stop, and in an entity swap only once nothing else of the swap can fail. `IngestorStartPlan`
decides whether the ingestor changed, independently of codec or route changes. Runtime installation
snapshots locally owned retiring inputs before withdrawing the installed revision, and the
composition root dispatches retirement. Passive revisions retain the
same plans, so removing an ingestor after `STOP` can still release its MQTT sessions. The MQTT
host prepares its rendered client configurations, connector plan and resource mounts once
per logical declaration on a node. Unit starts clone that immutable plan, preserving the global
instance indices and avoiding repeated identity scans.
Its connector compares validated session identities and subscriptions and cleans up obsolete
identities best-effort. An entity swap then prepares the changed sessions at the replacement
endpoint before its ingestor starts; after a rebuild, the replacement instance that starts retires
its own changed session before it first subscribes.
No Model, ingestor driver, or registry guard is retained across this transition. Ordinary shutdown
and ownership transfer with an unchanged input preserve external sessions. For Pulsar, a changed
owned input reaches retirement too: the connector compares the two resolved service endpoints,
qualified topics and subscription names before deciding whether to remove the preceding
subscription. An unchanged subscription is retained even when the replacement declares it
`PROVISIONED`; replacing its routes, codec, mode, type or instance count does not remove its
backlog.

A rebuild retires every input at once, before it removes the preceding execution, and waits for the
brokers that do not answer no longer than one removal needs: the driver's ten-second connection
timeout for Pulsar, and one connection's five-second budget for MQTT. The cluster's wait for a node
to apply a revision is the node unavailability timeout plus the runtime readiness propagation bound,
40 seconds by default, and it ends the domain's pause when it runs out, even on a node whose
preceding execution is still installed. So the retirements of one rebuild must never add up. An
entity swap retires its inputs one after another, once nothing else of it can fail, with its holds
engaged.

The emitter plan pairs its ordered relay inputs with one typed emitter and its applicable client,
codec, expression, flush, batching, and error contracts. A native `TO CLIENT` emitter has no
external client or codec. Its plan carries the exact output schema, acknowledging sequential or
parallel window, physical ACK timeout and retry policy, maximum rows and IPC bytes, construction
program, and attachment boundary. Registry validation rejects an incompatible schema or missing
batch contract before the plan can run. A flush-only dynamic change keeps that delivery contract;
a contract change replaces the endpoint and ends existing consumers. The host binds mounts and
programs before opening an emitter; reconnects and retries reuse the typed configuration and retained
prepared write. Swaps install consumer edges from the new plan. An emitter declared with
[instances](./emitters.md#emitter-instances) plans its units together: the plan records, for each
input relay, which relay units every instance serves (partition `p` for instance `p mod n`, an
unpartitioned relay's single unit for instance 0), and refuses a scheduled unit set that does not
match the declaration. Building, swapping and reassigning register exactly those units' consumer
edges, local or remote, for each instance placed on the node; an instance that serves none runs
no task. A reassignment swaps only the instances whose local placement changed. The connector
receives ingestor or emitter settings and per-record outcomes, never graph placement authority,
Models, ACK maps, or runtime state. [Connector Crates And The Connector Contract](./connector-contract.md) owns each
external transport's header, retry, ACK, and commit behavior. [Client Session Protocol](./client-session-protocol.md)
owns native consumer delivery and settlement.

A list of error arms is found by its node and the place of its route there, or by the node alone for
the node's own list, which is an emitter's only one, and a list that writes no arm has no plan. A
node's own list has no flush policy: what it sends is delivered at once. Each `SEND TO` is keyed by
its domain, owning node, that place, the position of its arm, the position of the action in the arm,
and its destination relay, so two routes to one relay never share one. The planner resolves the
eligible original input, the optional all-nullable partial output, captured materialized-state
shape, each condition, and each record's destination schema and exact parametrization, flush policy,
and ordered assignments, and whether each arm reads `input`. An arm that reads none is bound without
the `input` scope, so it also handles an error that arrives without a row, such as a payload an
ingestor refused before it became rows; the registry refuses an arm that reads `input` where its
class can arrive without one. Installation binds the programs against local capabilities once and
keeps each node's bound lists beside its error counters, so one lookup of a failed record's node
finds both. An ingestor takes the routing publication of the domain execution it is bound to, not
the domain's published routing, which an execution's first revision publishes only once its
ingestors have started, so a payload refused before it became rows reaches the ingestor's own list
from the first payload on. The record is offered to its bound list with a structured, non-sensitive
error reference, class, operation, fields, and timestamp. An arm that fails is reported and does not
acknowledge the source record, and no arm is offered that failure. A change of arms replaces the
bound lists with the installed revision. Buffered plans retain their prepared delivery queue and
exact worker handle. Binding starts no worker and retires no active route. Successful running
publication activates each prepared worker once, retires unselected/replaced workers and publishes
the complete routing snapshot. Failed and passive builds cannot replace running delivery. Subsequent
failed records send through the bound handle and wait for room in its bounded queue. Accepted
deliveries drain through the worker that already owns them, and a record whose worker retired before
it had room is published at once by the row that raised it. [Errors And
Diagnostics](./errors-and-diagnostics.md) owns the error taxonomy and public reporting contract.

## Placement, Resources, And Recovery

Each typed node carries its parametrization and schema fingerprint and the state components it may
own. Each unit carries its scheduled primary, assigned nodes, ownership transition, and guest-state
generations; [Execution Units](./partitioned-branches.md#execution-units) lists the units of each
graph node. State placement and restoration use the node and unit together. Each relay unit has one
execution owner; its optional materialized state has scheduler-selected replicas. A configured
listener is different: it runs on every live server node even when its graph node is not the local
primary. Each executing listener installs its own node-local metric checkpoint writer and restores
that checkpoint on restart. A spread ingestor instead captures the metrics of its exact instance
unit, including the physical-node contributions retained through ownership handoff.
Remote relay-consumer edges are derived from the same planned nodes and inputs as local tasks.

Planned handoff prepares a unit's state between two fingerprints of that unit's ownership. Its base,
which the move is planned against, covers the domain's Models, the topology the leader observed for
them, and the unit's committed placement and guest-state generations. Its target, which the move
commits, covers what the unit's node is declared as and the same of the unit. A committed change of
another unit therefore leaves the preparation valid, and so does a definition of another node that
commits behind the move before the destination installs either. So does an observed topology: the
external partitions an ingestor's units deal among themselves, and the partition count an inherited
parametrizer takes from them, change no state the move hands over. An ingestor's units hand over one
state, so each carries the fingerprints of all of them. Reassignment
then activates prepared state under the desired plan, fences the previous owner, and starts or
retains only the tasks that should execute here. A crash or disconnected owner follows the
control plane's failover and state-recovery rules; in-flight batches and ACKs do not survive it.
Restart reconstructs the plan from committed control-plane state and loads only state whose
published identity and generation match the desired placement. A processor task restores its
branches from its own plan: the plan carries the schema a window processor's retained rows are read
under, so the restore never reads the domain's routing snapshot, which installation publishes only
after it starts the tasks. The restore installs every branch its lifecycle names or none, and the
task takes no input until it has; [Restoring Processor Branches](./shutdown.md#restoring-processor-branches)
owns its retry and its failure semantics. A stopped domain reconstructs
passive surfaces; a running or paused domain reconstructs the applicable execution and intake
state. [Shutdown And Recovery](./shutdown.md), [WASM State And Recovery](./wasm-state.md) and
[Inferencer State And Recovery](./inferencer-state.md) own the detailed handoff, checkpoint,
duplicate-window, and restart guarantees.

An archive restore first publishes the restored models as a stopped domain and recomputes its
schedule. Archived node assignments are never installation authority. The coordinator requires
each archived entity's schema fingerprint to match the new schedule and stages its checkpoints on
the scheduled owner and replicas. Branch lifecycle is staged before WASM guest saves, and each
save uses the state generation from the published schedule. Each node atomically publishes its
complete replacement set through a small durable pointer to its verified generation namespace,
including an empty set on unassigned nodes, then clears passive handles. Restart and passive-state
loading select pointer, headers and checkpoint chunks from one database view. Checkpoint jobs
queued for a different namespace cannot cross into the new installation.
The replicated installation gate prevents `START` until all nodes finish. A retry of an unfinished
model step admits a new installation generation bound to its leader tenure, execution and lease;
a delayed preceding attempt cannot mutate the state or its handles after completion.
Materialized restore resolves the scheduled Arrow schema once, verifies bounded archive groups,
and installs the native checkpoint under the scheduled schema fingerprint combined with the
archived domain start generation. Native loading retains one database snapshot while reading
bounded sections. A `RESUME` completion changes the domain to running at that same generation
and mapping only after publication and passive-handle clearing on every target node. The new
running revision therefore binds generators and branch tasks to installed materialized rows.
Each generator task may retain one admitted remote source generation. Every occurrence resolves
its current source owner and describes the complete sealed identity before reusing that view;
owner, placement or envelope changes replace it. Quiescence, paused time, ending intake and read
failures discard the remote view. The cache belongs to the running task and is never an execution
plan, installed state, persisted checkpoint or restore authority.
[Backup And Restore Architecture](./backup-and-restore-architecture.md) owns archive cut modes,
state selection, skipped sections and the restore guarantees, and [Backup And
Restore](./backup-and-restore.md) the operator-visible statements, reports and limits.

Resource plans carry concrete pinned version numbers from the committed Models. Node binding
loads exactly those versions from its local resource store; it never resolves `LATEST` or reads
the catalog during execution. A rebinding is a validated model mutation that produces another
schedule and plan. [Resource Versions And Bindings](./resource-versions.md) owns upload completion,
pinning, rebinding, TLS refresh, and load failures.

## Failures, Guarantees, And Limits

Validation and schedule planning fail before an invalid candidate activates. A typed planning
report identifies the domain and failing part of the revision, with node, route, or reference
detail beneath it. Local binding can still fail when a pinned file is unavailable, a VM program
cannot compile against installed capabilities, a declared route cadence cannot be parsed for its
task, a module cannot prepare, or a connector cannot open. Materialized-state dependencies also
bind to the local relay state at this boundary. A local failure to build or change a domain's
execution is reported as `RuntimeError::BuildDomainExecution`, naming the domain, with the
`ExecutionBuildError` step that failed and that step's own report beneath it, as
[Errors And Diagnostics](./errors-and-diagnostics.md#absence-validation-and-planning) describes.
The runtime records the whole chain as the domain's instantiation error, and an ingestor's start
report as its transient error. It does not mark a failed cluster revision applied. Ingestor and emitter
delivery failures retain their existing ACK,
retry, and message-error classification. Diagnostics identify operations and fields without
including sensitive payload values.

The principal guarantees are one current plan shape, one complete typed revision per committed
domain schedule, no Model interpretation by production data-plane tasks, coherent node-local
routing publication, exact parametrization and schema identities, and retries of unsuccessful
revision applications. These do not make all cluster nodes switch simultaneously, persist in-flight
messages, guarantee an ingestor or emitter transport is available, or turn a connector's delivery
contract into exactly-once end-to-end delivery. Engine-specific resource, batch, expression,
and concurrency limits remain in their owning chapters.

Operators observe the committed schedule, domain lifecycle, applied node state, and typed
diagnostics through the existing control-plane and session surfaces. Runtime metrics and events
report node or connector failures without exposing payloads. A node that cannot apply a revision
reports the revision and why in its application progress, and a change that waits for that node
answers with the node and the reason. The execution plan itself is an internal, reconstructible
artifact, so it is not an independently persisted or user-editable graph.

## Task Dependency Binding

The endpoint plan resolves the domain's VHOST, path and declared kind. A running domain publishes
its Prometheus routes on every node through the same revision as its HTTP and WebSockets routes.
Each Prometheus endpoint owns one lock-free `PrometheusExpositionRegistry` on that node, shared
across the endpoint's hostnames; composition hands that registry to bound `PROMETHEUS EXPOSITION`
emitters running on the node through `EmitterHost::exposition_registry`, while non-owner nodes keep
an empty registry and serve an empty `200` exposition. Domain stop and endpoint removal withdraw
its routes through ordinary endpoint publication.

Installation publishes the bound error arms inside the domain routing snapshot. A failed record
retains that snapshot while the arms of its route handle it. Entity state identity and
checkpoint primary/executors/replicas publish through one stable assignment slot before reset callbacks;
WASM states retain that slot across schedule replacements. Task startup also binds connector
status, accounting, metric, freeze and domain-clock dependencies. Their runtime registries serve
registration, teardown and observers; recurring operations use the retained capabilities. See
[Data-Plane Concurrency](./data-plane-concurrency.md#retained-task-dependencies).

Emitter payload counters and current-work gauges share the task's retained interaction handle.
Preparation and write scopes update resolved children, without reaching the registry again.
Buffer and prepared-payload owners withdraw only their own gauge contributions when they retire;
process-local preparation totals survive those owner lifetimes.

## Replication Routing

State construction publishes resolved replication routes to the installed state and that unit's
assignment slot. A unit's assignment and materialized publication are keyed by its domain, node,
and unit; two units of one node never share an owner slot or checkpoint route. Schedule replacement,
branch eviction and unit, entity or domain teardown retire those
routes before removing registry entries. Frame handlers read the immutable route publication;
announcers and entity catch-up tasks retain their route or lifecycle and never revisit execution
or identity registries. See [Data-Plane Concurrency](./data-plane-concurrency.md#checkpoint-replication).

## Parameter Revisions

Schedule capture also includes each member's committed incarnation-bound capability record.
Planning excludes a node whose live incarnation has no matching claim, and the replicated fence
refuses a plan if any captured claim changed. Transaction preview bases include these records too.
Before its first runtime admission, a node waits for its own current claim to commit; a previous
run's stored assignments alone never activate work. Listener publication remains independent of
placement. [Node Settings](node-settings.md#committed-node-capabilities) owns announcement and
[Placement](placement.md#capacity-at-the-load-tier) owns capacity-weighted scores.

A coherent consensus runtime snapshot carries its committed parameter record alongside schedules
and domains. A node installs that policy before constructing its execution revision and reporting
prepared/ready. A returning node fences this step with the live revision used at construction and
verifies equal values as it catches up. It does not activate a locally stored graph before that
boundary. Policy installation changes no placement identity, stored state generation or ACK owner.

Emitter task installation consumes its decided configuration and pooled leases once at the
connector's open boundary. Transient recovery suspends and resumes that retained instance; it does
not lower another plan, rebind programs or acquire a second lease. Connection acquisition is a
resume operation and never changes the plan or the ownership of retained records and commits.

## Outward TLS Construction

A committed TLS policy is a validated pair of resolved algorithm selections. Runtime installation
projects the pair once into the node-owned TLS engine, and a connector takes that engine's handle
from the `tls_policy` service of its [host handle](./connector-contract.md#host-handles-and-declared-services),
as it takes the node's resolver and executor. A connector reads no Model and reparses no algorithm
text. Its retained rustls template resolves an immutable crypto
snapshot when a new connection is constructed. Certificate/trust/ALPN owners and driver lifetimes
stay independent of that publication. See [Algorithm Policy](cryptography.md#algorithm-policy).
