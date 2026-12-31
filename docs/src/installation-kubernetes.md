# Kubernetes Operator

The [Nervix Kubernetes Operator](https://github.com/nervix-io/nervix-k8s-operator) watches
namespaced `NervixCluster` resources across a Kubernetes cluster. For each resource, it creates the
services, StatefulSet, one persistent volume claim per Nervix node, and the certificates its nodes
authenticate each other with. It also coordinates one-time initialization of the `default` user and
of the cluster parameters a new cluster requests before scaling the StatefulSet to the requested
replica count.

## Prerequisites

Before installing the operator, ensure that:

- `kubectl` and Helm 3 can reach the Kubernetes cluster.
- The cluster has a default `StorageClass` that can provision persistent volumes.
- Your Kubernetes identity can create custom resource definitions and cluster-wide RBAC resources.
- Cluster nodes can pull images from `ghcr.io`.

## Install The Operator With Helm

The Helm chart is currently distributed in the operator repository rather than as a versioned chart
release. Clone the repository and install its bundled chart:

```bash
git clone --depth 1 https://github.com/nervix-io/nervix-k8s-operator.git

helm upgrade --install nervix-k8s-operator \
  ./nervix-k8s-operator/charts/nervix-k8s-operator \
  --namespace nervix-system \
  --create-namespace
```

Wait for the operator to become available:

```bash
kubectl --namespace nervix-system rollout status \
  deployment/nervix-k8s-operator
```

The chart installs the `NervixCluster` custom resource definition and deploys one operator that can
manage Nervix clusters in any namespace.

## Create The Initial User Secret

After bootstrap, rotate an existing cluster account with `ALTER USER … SET PASSWORD`, suspend or
re-enable another account with `ALTER USER … DISABLE` and `ALTER USER … ENABLE`, or permanently
retire any account (including the initial account, once another enabled login exists) with
`DELETE USER <name>`. Update the
deployments that use the account and open fresh client sessions. Each server ends the account's
earlier sessions when it applies a password change, suspension, or deletion. Initial user
provisioning is a single cluster decision: once bootstrap succeeds, keeping or changing the
bootstrap secret on a deployment never recreates a deleted initial user, adds a different account,
or resets an existing account on restart or pod recovery. If initial pod startup is interrupted
before bootstrap commits, retrying the bootstrap pod with the secret completes initialization.

Create a namespace and a Secret containing the initial password for the `default` user. Use a
password file that contains the exact password without a trailing newline, and do not commit that
file. The password needs at least 15 characters and at most 128 bytes
([The Password Profile](cryptography.md#the-password-profile)), and a node refuses to start with
any other.

```bash
kubectl create namespace nervix

kubectl --namespace nervix create secret generic nervix-initial-password \
  --from-file=password=/secure/path/to/password
```

The operator exposes this credential only to the first bootstrap pod. After authentication proves
that Nervix committed the user, the operator commits the requested
[cluster parameters](#cluster-parameters), restarts that pod without the credential and then scales
the cluster to the requested replica count.

## Create A Nervix Cluster

Save the following resource as `nervix-cluster.yaml`:

```yaml
apiVersion: nervix.io/v1alpha1
kind: NervixCluster
metadata:
  name: nervix
  namespace: nervix
spec:
  image: ghcr.io/nervix-io/nervix:al2023-latest
  replicas: 3
  clusterId: nervix-kube
  nodeTags:
    pool: general
    zone: local
  nodes:
    - name: node-2
      tags:
        pool: analytics
        role: data jobs
  initialClusterParameters:
    runtimeStateReplicaCount: 2
  initialUserPasswordSecretRef:
    name: nervix-initial-password
    key: password
  storage: 20Gi
  resources:
    cpuRequest: 250m
    memoryRequest: 512Mi
    memoryLimit: 3Gi
```

The example spells out the operator's defaults for each node's volume and container resources.
Each node checks its volume and its memory before it starts, and refuses to start when they cannot
hold its configuration; [Node Sizing](#node-sizing) explains what a node derives from these values
and what the defaults hold.

Apply it and watch the cluster become ready:

```bash
kubectl apply --filename nervix-cluster.yaml
kubectl --namespace nervix get nervixcluster nervix --watch
```

The `READY` count should eventually match `REPLICAS`. Inspect the objects owned by the operator with:

```bash
kubectl --namespace nervix get pods,services,persistentvolumeclaims
```

One operator can manage multiple Nervix clusters. Create each cluster as a separate
`NervixCluster`, usually in a separate namespace or with a distinct name in the same namespace.

## Node Sizing

The operator gives each node's container the CPU and memory requests `spec.resources.cpuRequest`
and `spec.resources.memoryRequest`, `250m` and `512Mi` by default, and the memory limit
`spec.resources.memoryLimit`, `3Gi` by default. It sets no CPU limit. A node sizes itself from the
limits of its container, as [Sizing A Node](sizing.md#the-two-inputs) describes:

- Its memory limit is `memoryLimit`. Every memory budget and its memory-pressure watermarks
  derive from it; the memory request, which Kubernetes schedules the
  pod by, does not change them.
- Its CPU count is every CPU the pod may run on, normally all of the Kubernetes node's CPUs, because
  a request sets no CPU quota. A CPU limit, from a LimitRange for example, becomes the node's CPU
  count, rounded down to whole CPUs and at least one.

The operator's startup command supplies each node's identity, addresses, interconnect TLS files,
database path, shutdown timeout, node tags and bootstrap options. `spec.logFilter` sets `RUST_LOG`.
The node uses its detected capacity to size its execution budgets.
`DESCRIBE CLUSTER` and `SHOW NODES` report each node's committed CPU count and memory.

With the default 3 GiB limit, a node derives 2,150.4 MiB for Data and the four extras together
(1,720.32 MiB for Data and 107.52 MiB for each extra) and 64 MiB of database caches, 2,214.4 MiB
that its startup check requires the limit to hold, and pauses its ingestors at 2,688 MiB of
allocated memory. These are ceilings rather than
allocations; leave room beside them for graph state, engine allocations and stacks. A memory limit
that cannot hold a node's budgets refuses that pod's start.

The volume, `spec.storage`, must be at least as large as each resource quota, 4 GiB for a resource
archive and 16 GiB for its extracted files by default, and the node's restore-staging quota follows
the volume. The default 20 GiB holds both, and a volume below a quota refuses the pod's start.
[Capacity Planning](capacity-planning.md#what-a-node-needs-to-start) gives the rules.

## Node Tags

`spec.nodeTags` sets tags for every Nervix node in the cluster. Each entry in `spec.nodes` adds
or replaces tags for one named Nervix node. A pod whose name ends in `-0` runs `node-1`.
The second pod runs `node-2` and receives `pool=analytics` and `role=data jobs` in this example.
All three nodes keep `zone=local`, and the first and third nodes keep `pool=general`.

The operator checks the [server's tag rules](node-settings.md#tags) before applying the pod
template. If a tag fails validation, the `NodeTagsValid` condition is `False` and its message
identifies the problem. An existing StatefulSet keeps its current template until the resource is
corrected. Read the committed tags with `SHOW NODES FORMAT JSON;`.

After upgrading an existing Helm installation, apply the updated
`charts/nervix-k8s-operator/crds/nervixclusters.nervix.io.yaml` from the operator checkout before
using either new field. The standalone example under `kube/resources/nervix.yaml` sets
`NERVIX_NODE_TAGS` in the pod template to give each pod the same tags.

## Cluster Parameters

Cluster parameters, such as the replica count, are policy the whole cluster shares. The operator
passes no cluster parameter option to any node. Restarting a pod, recreating it on its persistent
volume, rolling the StatefulSet and scaling it therefore change no parameter. The shipped
three-node example requests two replicas, so each piece of runtime state is replicated to both
other nodes. Parameters left out of the request keep the server's defaults (`RUNTIME_STATE_REPLICA_COUNT`
defaults to `1` on newly bootstrapped clusters; existing clusters keep whatever value they already
committed).

To start a new cluster with other values, request them in `spec.initialClusterParameters`:

```yaml
spec:
  initialUserPasswordSecretRef:
    name: nervix-initial-password
    key: password
  initialClusterParameters:
    runtimeStateReplicaCount: 2
```

`runtimeStateReplicaCount` is `RUNTIME_STATE_REPLICA_COUNT`: how many nodes besides its owner hold a replica of each piece of
runtime state. The operator commits the request while it initializes the cluster, after the
bootstrap pod accepts the initial password and before the operator removes it. Running the bootstrap
pod's own `nervix-cli`, it reads the committed values with `DESCRIBE CLUSTER` and commits every
requested value that differs with one `ALTER CLUSTER SET`. It decides the outcome from the committed
values it reads back, so an initialization that resumes after the bootstrap pod or the operator
restarted commits each value once. The cluster stays initializing until the request is committed,
and reports any refusal. The operator's ClusterRole lets it exec into pods for this.

`status.initialClusterParameters` records the values the operator committed. The
`InitialClusterParametersCommitted` condition reports on the request: `Pending`, or `Uncommitted`
with the refusal, while the cluster initializes; `Committed` once the request is committed;
`ChangedAfterInitialization` when the request changes afterwards; and `InitializationNotRequested`
for a cluster without `initialUserPasswordSecretRef`, which the operator does not initialize.
The operator never changes an initialized cluster's parameters. Change them with `ALTER CLUSTER SET`,
which `DESCRIBE CLUSTER` then reports with each node's running values.
[Cluster Parameters](sizing.md#cluster-parameters) lists every parameter with its default and
bounds.

## Interconnect Certificates

Nodes authenticate all node-to-node traffic with mutual TLS, as
[Peer Identity And Authentication](interconnect.md#peer-identity-and-authentication) describes. The
operator generates a certificate authority for each `NervixCluster` and keeps it in the
`<name>-interconnect-ca` Secret, which only the operator reads. It issues every node a certificate
signed by that authority into the `<name>-interconnect-tls` Secret, which the pods mount, and issues
a node's certificate again 30 days before it expires.

A node reads its credentials again only when its process receives SIGHUP, as [Node File
Reload](node-file-reload.md) describes, so the operator finishes every renewal
itself, pod by pod, without a restart. It waits until the renewed files have reached the running pod
the node runs in, then sends that pod's Nervix process SIGHUP, and then checks that the node presents
the renewed certificate on its interconnect listener; a node that does not is signalled again on a
later reconciliation, never more often than once a minute. A node whose credentials are current is
never signalled. The operator signals only a server image that handles SIGHUP; an earlier image
still reads its credentials on its own. A pod that is replaced reads the renewed files as it starts.

The `InterconnectCredentialsCurrent` condition of the `NervixCluster` reports the renewal, and its
message names each node that waits:

| Reason | Status | Meaning |
| --- | --- | --- |
| `Current` | `True` | Every running node presents the certificate the operator wrote for it |
| `AwaitingProjection` | `False` | The renewed files have not reached a node's pod yet |
| `AwaitingAdoption` | `False` | A node does not present its certificate yet: it was signalled, runs an image that reloads on its own, is starting, or could not be checked |
| `NotAdopted` | `False` | A node still presented another certificate a minute after its SIGHUP; its `node file reload refused` line names the input it refused |
| `Unverified` | `Unknown` | The operator could not list the cluster's pods, so it checked no node |

The operator reads the certificate a node presents on the node's interconnect port, 47395, at the
pod's address, so a NetworkPolicy that isolates the Nervix pods must admit the operator on that
port. Its ClusterRole lets it get and list pods and exec into them, and it keeps the signals it sent
in the resource's `status.credentialReloads`, so apply the current CRD with every operator upgrade.
Upgrade the operator before you move a cluster to a server image that reads its credentials only on
SIGHUP: an earlier operator never signals a node, which would then keep presenting its previous
certificate until its pod restarts. The current operator finishes renewals on server images of both
kinds. The operator renews only the interconnect credentials. It configures no session or console
HTTPS, no storage keys and no resolver files, so after changing such a file in a pod, send that
pod's node SIGHUP yourself:

```bash
kubectl exec <pod> -c nervix -- kill -HUP 1
```

Deleting the `<name>-interconnect-ca` Secret makes the operator generate a new authority and issue
every node a new certificate. Until every node has reloaded its credentials, nodes that trust
different authorities refuse each other's connections.

## Enable Local Access

For development clusters that need direct access from outside Kubernetes, add this to the
`NervixCluster` spec:

```yaml
  localAccess:
    enabled: true
```

Apply the updated resource:

```bash
kubectl apply --filename nervix-cluster.yaml
```

The default NodePorts are `31390` for the gRPC entry point, `31420` for the web console, and `31090`
for health and metrics. The operator also creates per-node NodePorts so clients redirected to the
leader can reach it.

Connect the CLI to the gRPC entry point:

```bash
nervix-cli --server http://<node-address>:31390
```

The [web console](client-tools-web-console.md) is available at
`http://<node-address>:31420/console/`. Omit `localAccess` for an in-cluster-only deployment.

## Shutdown And Grace Periods

Deleting a pod, draining a Kubernetes node, or rolling the StatefulSet sends `SIGTERM`, which starts
graceful shutdown: the node saves what it holds, moves its units to the other nodes within its
shutdown timeout, and tears down. The operator starts every node with `--shutdown-timeout 600s` and
sets `terminationGracePeriodSeconds: 720`, the shutdown timeout and two more minutes for the save
and the teardown, so the kubelet's `SIGKILL` does not cut a normal shutdown short. A node whose
units did not all move within the shutdown timeout logs a cluster disruption and exits with status
`1`; a node whose save never ends is killed when the grace period ends. If you change the shutdown
timeout, change the grace period with it.

After a vital service fails, a node gives its entire shutdown 30 seconds by default. To give each
node process 45 seconds, apply the current `NervixCluster` CRD and use matching operator and Nervix
images that support the override. Add the setting to your cluster manifest.

```yaml
spec:
  fatalShutdownTimeoutSeconds: 45
```

The operator passes this whole-second value to every new Nervix pod in its environment. Use `0`
for immediate exit, or omit the field to use the server default. An update to the setting rolls
the node pods. `DESCRIBE CLUSTER` reports the resolved value after they start. The 600-second
planned move timeout and 720-second termination grace period cover planned stops.

Note that `/readyz` reports whether the node has finished initializing, has loaded the committed
graphs since it started and currently knows a Raft leader; it does not turn negative when a node
begins terminating. A stopping node is therefore not
removed from Service endpoints by readiness alone. It stops accepting new client connections itself
in the first shutdown phase, and then takes part in nothing but saving and moving its own work.

A terminating node saves what it holds, then moves its units to a live peer when one is
available; when none is, its units stay saved on its volume and its restarted pod restores them.
Rolling one pod at a time keeps a peer available to receive that work, so ownership moves instead
of waiting for the pod to come back. See [Shutdown And Recovery](shutdown.md) for the phases, what
the save keeps and cuts, and what each ending preserves.

## Rolling Updates

A change to `spec.image`, `spec.resources` or the effective node tags changes the pod template.
Kubernetes rolls the StatefulSet by restarting one pod at a time, from the highest ordinal, and
waits for each restarted pod to be ready before the next. A pod is ready when its `/readyz` answers
200, once its node has installed the cluster's committed parameters, has loaded the committed graphs
and knows a leader, so the roll moves on only after the restarted node has rejoined and can run what
the cluster gives it. See [Rolling Changes](sizing.md#rolling-changes)
and [Reading DESCRIBE CLUSTER During A Roll](sizing.md#reading-describe-cluster-during-a-roll).

- **Cluster parameters.** The pods carry no option that seeds a parameter, so a roll changes no
  parameter, and every restarted node installs the committed record before it becomes ready. Run
  `ALTER CLUSTER SET` at any time, during a roll included.
- **Node capabilities.** A new `memoryLimit` gives each restarted node a new memory claim and new
  budgets, while the pods not yet restarted keep theirs; nodes run correctly with different claims,
  and `DESCRIBE CLUSTER` shows each claim committed for its node's new incarnation. Before lowering
  `memoryLimit`, check that the smaller limit still holds a node's budgets: a pod that cannot hold
  them refuses to start, and the roll waits on it.
- **Prerequisites.** Every pod keeps the default Raft heartbeat, gossip interval and clock-skew
  tolerance, the cluster identity `spec.clusterId` gives, or the resource's name without it, and the
  operator's certificate authority, so a roll moves no prerequisite that a node setting gives. The
  node-to-node wire contract, the consensus floors and the durability promise come from the build.
  When a new image differs from the running one in any of them, the first restarted pod is refused
  as it joins its peers, which still run the old image, and exits with status `1`. Kubernetes
  restarts it without it becoming ready, so the roll stops there while the other pods keep running.
  Revert `spec.image`, then delete that pod so the StatefulSet recreates it from the reverted
  template, as Kubernetes describes for a
  [forced rollback](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#forced-rollback).
- **Graphs.** A new image can hold a stricter rule than the running one, and then refuse a graph the
  cluster already committed. The first restarted pod joins its peers but loads no graph, because a
  node loads the graphs of every domain together. It does not become ready, so the roll stops there
  while the other pods keep running their graphs. Kubernetes sends no client of the Service to that
  pod, so ask the pod itself; the CLI prompts for the password:

  ```bash
  kubectl --namespace nervix exec -it <pod> -c nervix -- nervix-cli --command "SHOW CLUSTER STATUS;"
  ```

  Its `[warnings]` name the domain and the reason ([The Registry
  View](control-plane.md#the-registry-view)). Revert `spec.image` and delete that pod, as above; the
  reverted pod loads every graph again. Change the graph on the running version so that the new one
  accepts it too, then start the roll again.

## Production Considerations

Both the chart and the example currently default to rolling `latest` image tags. The two names move
together, and only to a pair that started a cluster together
([Deployment Qualification](#deployment-qualification)). The chart on the operator's main branch can
be ahead of the published operator image until the next publication. Pin reviewed operator and
Nervix image tags or digests before using this setup in production. Also choose storage, resource
requests, NodePort exposure, and Secret management appropriate for the cluster.

## Deployment Qualification

Nervix's Docker Build workflow deploys every publishable Amazon Linux 2023 server revision through
the operator on native amd64 and arm64 minikube runners. Both checks must pass before the workflow
can move `al2023-latest` and the operator's `latest`. They run for image-building pull requests from
this repository and manual builds; a pull request marked `no-docker` builds no image and runs no
deployment check.

Before its images build, a run selects one operator revision for both architectures. When the
operator repository has a branch with the name of the pull request's task branch, the run selects
that branch's head. Otherwise it selects the head of operator main. Each check installs the chart
and example of that revision with the operator image built from the same revision: the image the
operator's Docker Build publishes as `main-<revision>` for every main revision, or the task
branch's `cu-<task>-<architecture>` image. The check waits up to ten minutes for the image of a
revision merged just before the run. It refuses an operator image whose
`org.opencontainers.image.revision` label is missing or names another revision, before it starts a
cluster. So the chart, the example and the operator program it deploys always come from one
revision.

Each check resolves the server image built by that run and the selected operator image to registry
digests, records both images, their revisions and the tags they were requested by, and changes only
the example's server image. It waits for user initialization, all three pods running that exact image, and a leader with
three Raft voters reported by `SHOW CLUSTER STATUS` through the bootstrap NodePort. The CLI comes
from the tested server image and signs in with the initial password held by the Secret the example's
cluster names. It checks that each pod answers HTTP on endpoint port 8080 and accepts
TCP on endpoint port 8443. A graph must configure a TLS virtual host before port 8443 can complete
a TLS handshake. Through `DESCRIBE CLUSTER`, the check requires the example's replica
count of 2 to be committed and running at its committed revision on all three nodes. It then
reads `SHOW NODES FORMAT JSON;` and compares every live node's committed tags with the merged
common and per-node tags in the example. It deletes the bootstrap pod and waits for a new pod
identity on the same persistent volume claim and all three pods ready on the tested image. It
checks three-voter membership, the same replica policy revision and the same tags again. A missing
node, missing or different tag, unapplied parameter value or changed policy revision fails the check.

Each check also qualifies certificate renewal in both rollout orders. Before the tested image, it
deploys the example on the server image the example ships, `al2023-latest`, the most recently
verified one, and renews `node-2`'s interconnect certificate by removing it from the
`nervix-interconnect-tls` Secret, so that the operator issues a new one from the same authority. It
waits until the operator reports `InterconnectCredentialsCurrent` with no signal left waiting for
adoption, requires that no pod was replaced or restarted, and checks three-voter membership again.
An image whose server process does not catch SIGHUP must reach that state without any signal: its
log shows no reload signal and the operator's log shows no SIGHUP sent to its pod. An image that
catches SIGHUP must log `node file reload applied` with `changed=interconnect credentials`. The
check then deletes that cluster with its namespace and volumes. It removes the cluster's pods at
once rather than waiting out their graceful stop, since that cluster is discarded, and then waits
until the namespace is gone. After the bootstrap replacement on the tested
image, it renews `node-2` the same way and requires the reload the operator's SIGHUP starts, the
condition, the same pods and membership. It then gives `node-2` credentials that the node refuses
and that the operator keeps: a certificate the cluster's authority signs with the node's exact names
and a long validity but only the server-auth purpose. The operator signals the node, and the node
logs `node file reload refused` naming its interconnect credentials and keeps its certificate. The
operator reports `NotAdopted` and signals the node again a minute later. The check then removes
those credentials. The operator issues valid ones, and the node applies them, with the same pods and
membership. To sign the refused certificate, the check reads the test cluster's authority key into
a private temporary directory, which it deletes. It writes the replacement into a file of that
directory and never passes a private key on a command line or keeps one among its artifacts.

While it waits, the check reads the deployment's pods. A container that ends with status 2, which
the server uses only when it refuses its command line, ends the check at once: the same command line
is refused again on every restart. The failure names the pod, the server's `error:` and `tip:` lines,
such as `unexpected argument '--http-listen-addr' found`, and both images with the revisions they
were built from. The pod's log is kept as `command-line-refusal.log`.

The workflow retains image identities, Kubernetes observations, endpoint port checks, policy descriptions and node tag
reports before and after the restart, the expected tags, the recorded revision and pod and volume
claim identities, command output, and current and previous pod logs. The check deletes its
minikube profile after success, failure or cancellation.

After both checks pass, the workflow publishes the run's `<timestamp>-al2023` manifest from the two
server images the checks deployed. A run that selected operator main then moves the published pair:
the operator's `latest` to the operator image both checks deployed, then `al2023-latest` to the
run's manifest. It reads both names back and requires the digests it published. If the server's
name cannot move, the operator's name returns to its previous image, so neither name moves alone.
One publication runs at a time, so two runs never interleave their pairs. A run that selected a
task's unmerged operator branch moves neither name. The operator repository publishes only
per-revision images and never moves `latest` itself, and its package grants this repository's
workflows write access for this step. Names move in the order runs finish, as `al2023-latest`
always has, so a run that started earlier and finishes later can publish an older verified pair.

This qualifies the default deployment's startup command, interconnect certificates, memory limits
and initialization sequence, and retention of the committed replica policy across the bootstrap
pod's restart. Minikube's hostpath provisioner reports the host filesystem's capacity;
it does not enforce the example's `20Gi` claim as a filesystem size. A passing deployment therefore
does not qualify volume-size enforcement, another storage provisioner, or production availability.
The [startup preflight](node-settings.md#the-startup-preflight) retains its separate volume tests.

Changes to the server's command line, startup settings or initialization contract must keep the
operator's generated startup command, chart and example current in the same delivery. The server
PR's deployment check is required evidence for that work. The operator change goes on a branch with
the server task branch's name, so the server pull request's checks deploy it. Neither published name
moves until both changes have merged. The first run on operator main after that verifies the new
pair and publishes it. Between the two merges of a rename, the deployment checks of other pull
requests fail on the refused option, so the two merge back to back. The operator's own workflow also checks
changes to its repository: it interrupts the example's initialization by stopping the operator and
recreating the bootstrap pod, then restarts and recreates pods on their volumes, rolls and scales
the StatefulSet, and changes the parameter request. After each step every pod must start and the
cluster must keep its committed parameters. It does not replace the server-image checks.
