# Docker

Nervix publishes a rolling multi-architecture Amazon Linux 2023 image to
`ghcr.io/nervix-io/nervix:al2023-latest`. The image contains `nervix-server`, `nervix-cli`, and
`nervix-plexus-format`. The examples on this page create a three-node cluster for local evaluation.

For a reproducible or production deployment, replace the rolling tag with a reviewed timestamped
tag or image digest. Use TLS, a secret manager, and a client-reachable advertise hostname instead
of the local-development defaults shown here.

## Native Session TLS

Provision a session certificate chain and matching private key for each node. Mount the node's
certificate directory read-only, for example with
`--volume "$PWD/session-tls/node-1:/etc/nervix/session:ro"`, and add these environment variables
to its `docker run` command:

| Variable | Example value |
|---|---|
| `NERVIX_CLIENT_SESSION_GRPC_SERVER_TRANSPORT_MODE` | `https` |
| `NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTPS_LISTEN_ADDR` | `0.0.0.0:47390` |
| `NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTPS_ADVERTISE_ADDR` | `nervix.example.com:47390` |
| `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_CERT` | `/etc/nervix/session/chain.pem` |
| `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_KEY` | `/etc/nervix/session/key.pem` |

Publish the HTTPS listener's port and choose a client-reachable advertised host and port for
every node. The leaf certificate must cover that advertised hostname or IP address. Clients
verify it against their configured CA, as shown in [Native Session TLS](installation-cargo.md#native-session-tls).
The server validates and loads the files at startup. To rotate them, replace the files in the
mounted directory and send the container SIGHUP, for example `docker kill --signal HUP <container>`:
the node [reloads its files](node-file-reload.md) and presents the new
certificate without a restart. Mount the directory rather than each file, or replace each file in
place, since a bind mount of a single file keeps the file it was given when the container started.

The console has separate HTTPS listener and certificate options. Its explicit advertised host
and port must reach that HTTPS listener when it is enabled; see [Web Console](client-tools-web-console.md#opening-the-console).

## CUDA Images

Build a local CUDA image from a repository checkout with `just docker-build-cuda`; the build
requirements are in [Developing Nervix](developing-nervix.md#build-container-images). The image
uses the `cuda` target in `Dockerfile.al2023`; the CPU image uses the `cpu` target. Both copy
the same Nervix binaries from one shared builder stage. The CUDA image
contains ONNX Runtime 1.30.0's CUDA 13 provider, CUDA 13.2.2, and cuDNN 9.25.1. It supports Linux
AMD64 and pins the base to Amazon Linux 2023's minimal image
`public.ecr.aws/amazonlinux/amazonlinux:2023.12.20261204.0-minimal` and its image digest. CUDA
and cuDNN, from NVIDIA's Amazon Linux 2023 repository, occupy one layer directly above that
base; the repository is disabled once they are installed. The next layer updates and upgrades
Amazon Linux packages while CUDA and cuDNN stay at their pinned versions. Nervix's layers follow and
reuse that CUDA layer across application builds.

To expose an NVIDIA GPU, install a host driver supporting CUDA 13.2 and the NVIDIA Container
Toolkit, set `NERVIX_IMAGE=nervix:cuda`, and add `--gpus all` to the `docker run` commands below.
The container toolkit supplies the host driver; CUDA and cuDNN are supplied by the image.

## FIPS Images

Build a local FIPS candidate image from a repository checkout with `just docker-build-fips`, the CPU
image for Linux AMD64 or ARM64, or `just docker-build-cuda-fips`, the CUDA image for Linux AMD64;
the build requirements are in [Developing Nervix](developing-nervix.md#build-container-images). They
use the `cpu-fips` and `cuda-fips` targets in `Dockerfile.al2023`. Their `nervix-server`, each of
its CPU-dispatch payloads and `nervix-cli` are built on AWS-LC's FIPS module, AWS-LC FIPS 4.2.0
from `aws-lc-fips-sys`, and link no other cryptography library; the build produces no image
otherwise. Run them as the CPU and CUDA images, with `NERVIX_IMAGE=nervix:fips` or
`NERVIX_IMAGE=nervix:cuda-fips` in the commands below.

A FIPS image is a candidate. Its label `io.nervix.fips.qualification` is `candidate`, and
`io.nervix.crypto.module` names its module. It claims no validated module until release
qualification; [FIPS Module Claims](cryptography.md#fips-module-claims) decides what a released
image and each deployment of it may claim. Print the module an executable runs, without starting a
node:

```bash
docker run --rm nervix:fips nervix-server crypto-module
```

It prints `{"mode":"fips","version":"AWS-LC FIPS 4.2.0","approved_mode":true}` and fails when the
module fails a check. A FIPS server verifies its module the same way in its [startup
preflight](node-settings.md#the-startup-preflight) and refuses to start when a check fails. It also
loads only the ONNX Runtime the image packages, at `/usr/local/lib/libonnxruntime.so`: started with
an `ORT_DYLIB_PATH` that names another library, it refuses to start, since every node loads ONNX
Runtime before it serves ([Detected Properties](node-settings.md#detected-properties)).

Release qualification covers the shipped image and the security operations Nervix controls.
Assess how you configure and use your connectors, including their peers, TLS, credentials and
storage settings, as part of your deployment. See
[Customer connector uses](cryptography.md#customer-connector-uses).

## Run Three Nodes With Docker

Choose the image and initial password. The password environment variable is expanded by the shell
and passed only to the bootstrap node, which creates the default user with it. The other nodes need
no password: they read that user from the cluster, and a node that stops gracefully asks the leader
to drain it under its node certificate. The password needs at least 15 characters and at most 128 bytes
([The Password Profile](cryptography.md#the-password-profile)), and a node refuses to start with
any other. Initial provisioning runs once when the cluster user directory is uninitialized: after
bootstrap completes, restarting a container with `NERVIX_INITIAL_USER_PASSWORD` still set never
recreates a deleted initial account or resets an existing password.

```bash
export NERVIX_IMAGE=ghcr.io/nervix-io/nervix:al2023-latest
export NERVIX_INITIAL_USER_PASSWORD='replace-with-a-password'

docker network create nervix
docker pull "$NERVIX_IMAGE"
```

Provision a CA and one certificate/key pair per node under `./tls` before starting the containers:

```text
tls/ca.pem
tls/node-1.pem
tls/node-1-key.pem
tls/node-2.pem
tls/node-2-key.pem
tls/node-3.pem
tls/node-3-key.pem
```

Each node certificate must permit TLS server and client authentication. It must contain its Docker
hostname (`nervix-1`, `nervix-2`, or `nervix-3`) as a DNS SAN and exactly one identity URI matching
its configured cluster and node, such as `nervix://cluster/nervix-docker/node/node-1`. Sign all
three certificates with the CA in `ca.pem`.

Start the bootstrap node:

```bash
docker run --detach \
  --name nervix-1 \
  --hostname nervix-1 \
  --network nervix \
  --restart unless-stopped \
  --stop-timeout 720 \
  --volume nervix-node-1-data:/var/lib/nervix \
  --volume "$PWD/tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro" \
  --volume "$PWD/tls/node-1.pem:/etc/nervix/interconnect/node.pem:ro" \
  --volume "$PWD/tls/node-1-key.pem:/etc/nervix/interconnect/node-key.pem:ro" \
  --publish 47391:47391 \
  --publish 47421:47420 \
  --publish 9091:9090 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR=0.0.0.0:47391 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR=127.0.0.1:47391 \
  --env NERVIX_WEB_CONSOLE_LISTEN_ADDR=0.0.0.0:47420 \
  --env NERVIX_WEB_CONSOLE_ADVERTISE_ADDR=127.0.0.1:47421 \
  --env NERVIX_OBSERVABILITY_LISTEN_ADDR=0.0.0.0:9090 \
  --env NERVIX_CLUSTER_ID=nervix-docker \
  --env NERVIX_NODE_ID=node-1 \
  --env NERVIX_NODE_TAGS=rack=r1 \
  --env NERVIX_INTERCONNECT_LISTEN_ADDR=0.0.0.0:47395 \
  --env NERVIX_INTERCONNECT_ADVERTISE_ADDR=nervix-1:47395 \
  --env NERVIX_INTERCONNECT_TLS_CA=/etc/nervix/interconnect/ca.pem \
  --env NERVIX_INTERCONNECT_TLS_CERT=/etc/nervix/interconnect/node.pem \
  --env NERVIX_INTERCONNECT_TLS_KEY=/etc/nervix/interconnect/node-key.pem \
  --env NERVIX_ALLOW_BOOTSTRAP=true \
  --env NERVIX_INITIAL_USER_PASSWORD \
  "$NERVIX_IMAGE"
```

Start the other two nodes. Both discover the cluster through `nervix-1` on the private Docker
network:

Keep each node's named data volume across restarts. Once the three nodes have joined, their Raft
membership retains the advertised interconnect names. If `nervix-1` stops while the other nodes
continue, it uses those names to find a survivor when it restarts; it does not need a second
configured bootstrap host. The joining nodes still use `NERVIX_CLUSTER_BOOTSTRAP_HOST` for their
first contact with a fresh cluster. Once they have recovered Raft peer endpoints from their volumes,
they can restart while that bootstrap host does not resolve and rejoin through another peer whose
name resolves. Keep the other members' advertised names resolvable to the restarting node.

```bash
docker run --detach \
  --name nervix-2 \
  --hostname nervix-2 \
  --network nervix \
  --restart unless-stopped \
  --stop-timeout 720 \
  --volume nervix-node-2-data:/var/lib/nervix \
  --volume "$PWD/tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro" \
  --volume "$PWD/tls/node-2.pem:/etc/nervix/interconnect/node.pem:ro" \
  --volume "$PWD/tls/node-2-key.pem:/etc/nervix/interconnect/node-key.pem:ro" \
  --publish 47392:47391 \
  --publish 47422:47420 \
  --publish 9092:9090 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR=0.0.0.0:47391 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR=127.0.0.1:47392 \
  --env NERVIX_WEB_CONSOLE_LISTEN_ADDR=0.0.0.0:47420 \
  --env NERVIX_WEB_CONSOLE_ADVERTISE_ADDR=127.0.0.1:47422 \
  --env NERVIX_OBSERVABILITY_LISTEN_ADDR=0.0.0.0:9090 \
  --env NERVIX_CLUSTER_ID=nervix-docker \
  --env NERVIX_NODE_ID=node-2 \
  --env NERVIX_NODE_TAGS=rack=r2 \
  --env NERVIX_INTERCONNECT_LISTEN_ADDR=0.0.0.0:47395 \
  --env NERVIX_INTERCONNECT_ADVERTISE_ADDR=nervix-2:47395 \
  --env NERVIX_INTERCONNECT_TLS_CA=/etc/nervix/interconnect/ca.pem \
  --env NERVIX_INTERCONNECT_TLS_CERT=/etc/nervix/interconnect/node.pem \
  --env NERVIX_INTERCONNECT_TLS_KEY=/etc/nervix/interconnect/node-key.pem \
  --env NERVIX_CLUSTER_BOOTSTRAP_HOST=nervix-1:47395 \
  "$NERVIX_IMAGE"

docker run --detach \
  --name nervix-3 \
  --hostname nervix-3 \
  --network nervix \
  --restart unless-stopped \
  --stop-timeout 720 \
  --volume nervix-node-3-data:/var/lib/nervix \
  --volume "$PWD/tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro" \
  --volume "$PWD/tls/node-3.pem:/etc/nervix/interconnect/node.pem:ro" \
  --volume "$PWD/tls/node-3-key.pem:/etc/nervix/interconnect/node-key.pem:ro" \
  --publish 47393:47391 \
  --publish 47423:47420 \
  --publish 9093:9090 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR=0.0.0.0:47391 \
  --env NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR=127.0.0.1:47393 \
  --env NERVIX_WEB_CONSOLE_LISTEN_ADDR=0.0.0.0:47420 \
  --env NERVIX_WEB_CONSOLE_ADVERTISE_ADDR=127.0.0.1:47423 \
  --env NERVIX_OBSERVABILITY_LISTEN_ADDR=0.0.0.0:9090 \
  --env NERVIX_CLUSTER_ID=nervix-docker \
  --env NERVIX_NODE_ID=node-3 \
  --env NERVIX_NODE_TAGS=rack=r3 \
  --env NERVIX_INTERCONNECT_LISTEN_ADDR=0.0.0.0:47395 \
  --env NERVIX_INTERCONNECT_ADVERTISE_ADDR=nervix-3:47395 \
  --env NERVIX_INTERCONNECT_TLS_CA=/etc/nervix/interconnect/ca.pem \
  --env NERVIX_INTERCONNECT_TLS_CERT=/etc/nervix/interconnect/node.pem \
  --env NERVIX_INTERCONNECT_TLS_KEY=/etc/nervix/interconnect/node-key.pem \
  --env NERVIX_CLUSTER_BOOTSTRAP_HOST=nervix-1:47395 \
  "$NERVIX_IMAGE"
```

The host ports are:

| Node | gRPC | Web console | Health and metrics |
|---|---:|---:|---:|
| `node-1` | `47391` | `47421` | `9091` |
| `node-2` | `47392` | `47422` | `9092` |
| `node-3` | `47393` | `47423` | `9093` |

Connect an installed [CLI](client-tools-cli.md) to `http://127.0.0.1:47391`, or open the
[web console](client-tools-web-console.md) at `http://127.0.0.1:47421/console/`, and run:

```text
SHOW CLUSTER STATUS;
```

The cluster status should show one local node, two live peer nodes, and all three nodes in the Raft
membership. The CLI follows leader redirects through the three published gRPC ports.

A newly bootstrapped cluster starts with `RUNTIME_STATE_REPLICA_COUNT = 1`, so each piece of
runtime state keeps one replica beside its owner as soon as a second node is available (on a
single-node deployment, `SHOW CLUSTER STATUS` reports stateful units with `requested_replicas=1`
until a second node joins, or until you explicitly set `0`). From the same session, you can raise
the count to two replicas so that state is replicated to both other nodes:

```text
ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;
```

`RUNTIME_STATE_REPLICA_COUNT` is a cluster parameter: the whole cluster holds one committed value of it, which
`DESCRIBE CLUSTER` reports with the value each node runs. The containers deliberately carry no
cluster parameter option such as `NERVIX_RUNTIME_STATE_REPLICA_COUNT`. Such an option seeds a parameter only on
the very first start of the bootstrapping node and refuses every other start, so the joining nodes
would not start and `nervix-1` could not restart. [Sizing A Node](sizing.md#cluster-parameters)
lists every parameter.

Each node advertises its container name, such as `nervix-1:47395`, and finds its peers by those
names through Docker's embedded DNS, which Docker names in the container's `/etc/resolv.conf`. A
node resolves peer names, and the hosts its connectors reach, with its own asynchronous resolver
from that file and `/etc/hosts`, read at startup and again only when SIGHUP asks the node to
[reload its files](node-file-reload.md); [Name Resolution](name-resolution.md) describes the
options that point it at other files or name servers, and what it does not support.

`docker stop` sends each node `SIGTERM`, which starts graceful shutdown, and kills a container only
if its node is still running when the stop timeout ends. A stopping node saves what it holds, moves
its units to the other nodes within its shutdown timeout, ten minutes by default, and tears down.
The `--stop-timeout 720` above keeps Docker waiting for the shutdown timeout and two more minutes
for the save and the teardown, so Docker does not kill a node partway through a normal shutdown;
with Docker's default of ten seconds, a node could be killed partway through its save.
[Shutdown And Recovery](shutdown.md#deployment-grace-periods) explains what a node loses when its
grace period ends first.
Stop the nodes, then remove the containers and private network:

```bash
docker stop nervix-1 nervix-2 nervix-3
docker rm nervix-1 nervix-2 nervix-3
docker network rm nervix
```

The named volumes remain so the cluster can be recreated with its state intact. Removing
`nervix-node-1-data`, `nervix-node-2-data`, and `nervix-node-3-data` permanently deletes that
state.

## Run Three Nodes With Docker Compose

Save the following as `docker-compose.yml`:

```yaml
x-nervix-common: &nervix-common
  image: ${NERVIX_IMAGE:-ghcr.io/nervix-io/nervix:al2023-latest}
  restart: unless-stopped
  stop_grace_period: 720s
  environment: &nervix-environment
    NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_LISTEN_ADDR: 0.0.0.0:47391
    NERVIX_WEB_CONSOLE_LISTEN_ADDR: 0.0.0.0:47420
    NERVIX_OBSERVABILITY_LISTEN_ADDR: 0.0.0.0:9090
    NERVIX_CLUSTER_ID: nervix-docker
    NERVIX_INTERCONNECT_LISTEN_ADDR: 0.0.0.0:47395
    NERVIX_INTERCONNECT_TLS_CA: /etc/nervix/interconnect/ca.pem
    NERVIX_INTERCONNECT_TLS_CERT: /etc/nervix/interconnect/node.pem
    NERVIX_INTERCONNECT_TLS_KEY: /etc/nervix/interconnect/node-key.pem
  networks:
    - nervix

services:
  nervix-1:
    <<: *nervix-common
    hostname: nervix-1
    environment:
      <<: *nervix-environment
      NERVIX_NODE_ID: node-1
      NERVIX_NODE_TAGS: rack=r1
      NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR: 127.0.0.1:47391
      NERVIX_WEB_CONSOLE_ADVERTISE_ADDR: 127.0.0.1:47421
      NERVIX_INTERCONNECT_ADVERTISE_ADDR: nervix-1:47395
      NERVIX_ALLOW_BOOTSTRAP: "true"
      NERVIX_INITIAL_USER_PASSWORD: ${NERVIX_INITIAL_USER_PASSWORD:?set NERVIX_INITIAL_USER_PASSWORD}
    ports:
      - "47391:47391"
      - "47421:47420"
      - "9091:9090"
    volumes:
      - nervix-node-1-data:/var/lib/nervix
      - ./tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro
      - ./tls/node-1.pem:/etc/nervix/interconnect/node.pem:ro
      - ./tls/node-1-key.pem:/etc/nervix/interconnect/node-key.pem:ro

  nervix-2:
    <<: *nervix-common
    hostname: nervix-2
    depends_on:
      - nervix-1
    environment:
      <<: *nervix-environment
      NERVIX_NODE_ID: node-2
      NERVIX_NODE_TAGS: rack=r2
      NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR: 127.0.0.1:47392
      NERVIX_WEB_CONSOLE_ADVERTISE_ADDR: 127.0.0.1:47422
      NERVIX_INTERCONNECT_ADVERTISE_ADDR: nervix-2:47395
      NERVIX_CLUSTER_BOOTSTRAP_HOST: nervix-1:47395
    ports:
      - "47392:47391"
      - "47422:47420"
      - "9092:9090"
    volumes:
      - nervix-node-2-data:/var/lib/nervix
      - ./tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro
      - ./tls/node-2.pem:/etc/nervix/interconnect/node.pem:ro
      - ./tls/node-2-key.pem:/etc/nervix/interconnect/node-key.pem:ro

  nervix-3:
    <<: *nervix-common
    hostname: nervix-3
    depends_on:
      - nervix-1
    environment:
      <<: *nervix-environment
      NERVIX_NODE_ID: node-3
      NERVIX_NODE_TAGS: rack=r3
      NERVIX_CLIENT_SESSION_GRPC_SERVER_HTTP_ADVERTISE_ADDR: 127.0.0.1:47393
      NERVIX_WEB_CONSOLE_ADVERTISE_ADDR: 127.0.0.1:47423
      NERVIX_INTERCONNECT_ADVERTISE_ADDR: nervix-3:47395
      NERVIX_CLUSTER_BOOTSTRAP_HOST: nervix-1:47395
    ports:
      - "47393:47391"
      - "47423:47420"
      - "9093:9090"
    volumes:
      - nervix-node-3-data:/var/lib/nervix
      - ./tls/ca.pem:/etc/nervix/interconnect/ca.pem:ro
      - ./tls/node-3.pem:/etc/nervix/interconnect/node.pem:ro
      - ./tls/node-3-key.pem:/etc/nervix/interconnect/node-key.pem:ro

networks:
  nervix:

volumes:
  nervix-node-1-data:
  nervix-node-2-data:
  nervix-node-3-data:
```

Set the required initial password and start the cluster from the directory containing that file:

```bash
export NERVIX_INITIAL_USER_PASSWORD='replace-with-a-password'
docker compose up --detach
```

Set `NERVIX_IMAGE` before `docker compose up` to use a pinned tag or digest instead of
`al2023-latest`. Once the nodes have joined, set the replica count once with
`ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;`, as for the `docker run` cluster above.

Inspect the containers and follow their logs:

```bash
docker compose ps
docker compose logs --follow
```

Use the same host ports in the table above. Stop the cluster while preserving its volumes:

```bash
docker compose down
```

`docker compose down` sends each node `SIGTERM` and waits up to the file's `stop_grace_period` of 720
seconds, each node's ten-minute shutdown timeout and two more minutes for its save and teardown,
for graceful shutdown to finish before it kills a container. When every node stops at once, no node
can take another's units, so each saves what it holds and stops without waiting for its shutdown
timeout. To permanently delete all three nodes' persisted state, add `--volumes`.

## Size The Containers

A node sizes its worker pools, memory budgets and memory-pressure watermarks from
the CPUs and memory its container may use, as [Sizing A Node](sizing.md) describes. The examples
above set no container limits, so each node counts every CPU of the Docker host and the host's
physical memory, and the three nodes on one host each size themselves for all of it. Give each
container its share with Docker's limits, which the node detects as its CPU count and memory
limit: add `--cpus 2 --memory 2g` to each `docker run` command, or `cpus: 2` and `mem_limit: 2g` to
each Compose service. With 2 GiB, a node derives 963 MiB of execution budgets, 128 MiB of client
credit and 64 MiB of database caches, and pauses its ingestors at 1,792 MiB of allocated memory. A
memory limit that cannot hold a node's budgets refuses its start.

To size a node for a capacity its limits do not express, set `NERVIX_NODE_CPU_COUNT` and
`NERVIX_NODE_MEMORY_LIMIT`, such as `--env NERVIX_NODE_MEMORY_LIMIT=2GiB`. They change what the node sizes
itself from and the claim it announces, and limit nothing: the container's limits still apply.
Every other node setting takes its environment variable the same way, and the
[nervix-server Reference](nervix-server-reference.md) lists them.

## Change Settings And Images

To change a node setting or the image, recreate one container at a time on its own volume: stop
and remove it, then run it again with the changed setting or image and the same `--volume`. With
Compose, edit one service and run `docker compose up --detach --no-deps nervix-3`, naming that
service. Before recreating the next node, check with `DESCRIBE CLUSTER` that the recreated node's
capabilities are committed for its new incarnation and that every node runs the committed parameter
revision; [Reading DESCRIBE CLUSTER During A Roll](sizing.md#reading-describe-cluster-during-a-roll)
explains the lines.

- A node capability, such as `NERVIX_NODE_MEMORY_LIMIT` or an execution pool, may differ between nodes.
- A prerequisite timing, `NERVIX_RAFT_HEARTBEAT_INTERVAL`, `NERVIX_GOSSIP_INTERVAL` or
  `NERVIX_CLOCK_SKEW_TOLERANCE`, moves by less than a factor of two in each round of restarts.
- The image's build fixes the node-to-node wire contract, the consensus floors and the durability
  promise. A node on a build that differs from its peers in one of them is refused as it joins and
  exits with status `1`; run it again on the previous image.
- A cluster parameter never changes with a container. Change it with `ALTER CLUSTER SET`, and keep
  its option out of every container's environment.

[Rolling Changes](sizing.md#rolling-changes) gives the guarantees that hold while nodes run
different values.
