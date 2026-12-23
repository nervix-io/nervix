# Node File Reload

A node runs with files its administrator gives it: the credentials it proves itself to its peers
with, the certificates its client-session and web-console listeners present, the resolver
configuration and hosts file it resolves names with, and the storage-key document with the secrets
it names. Those files change while the node runs. A certificate is renewed, a key generation is
added, a name server moves. The node reads them as it starts, and again only when its process
receives SIGHUP. Then it reads all of them, checks the whole new set, and uses it only if every
check passed. Otherwise it keeps everything it had and logs why. Nothing else makes a node read its
files again: not a changed file, not elapsed time, and not an earlier attempt that failed.

This chapter owns that contract: which files take part, what the node does with them as it starts,
how a request to reload is admitted, the round of checks and the apply, what files that did not
change do, what each attempt reports, how signals overlap and how a stop ends an attempt, how to
tell what a running node uses, the renewal the Kubernetes operator drives on it, and the checklist
for a new file a node reads. What each file is checked for, and what replacing it changes, belong
to the chapter of the subsystem that uses it, and this chapter links to them rather than restating
them:

- [Cluster Interconnect](interconnect.md#peer-identity-and-authentication) owns the checks of the
  interconnect credentials, and [Connection And Credential
  Lifecycle](interconnect.md#connection-and-credential-lifecycle) what a replacement does to the
  connections between nodes and to the node's trust root.
- [Cryptography](cryptography.md#outward-tls-policy) owns the outward TLS policy the listener
  certificates are loaded and presented under, and the fixed algorithms of [Interconnect
  TLS](cryptography.md#interconnect-tls).
- [Client Session Protocol](client-session-protocol.md#native-grpc) owns the session listener's
  HTTPS identity, and [Web Console](client-tools-web-console.md#opening-the-console) the console's.
- [Name Resolution](name-resolution.md#resolver-lifetime) owns the resolver's files and what a
  reload keeps.
- [Storage Keys](storage-keys.md#reading-changes) owns the key document, its secrets, the rules for
  replacing it and the metrics it reports.
- [Shutdown And Recovery](shutdown.md#stop-requests) owns the signals and the stop, and [Process
  Exit](shutdown.md#process-exit) the end of the process.
- [Kubernetes Operator](installation-kubernetes.md#interconnect-certificates) is the administrator's
  guide to the renewal the operator drives.
- [Node Settings](node-settings.md#the-servers-settings) owns the options and their names.

## What A Reload Reads

A reload reads the files these options of `nervix-server` name. Each option also takes its value
from the environment variable beside it.

| Option | Environment variable | Default | What the file holds | Read by a reload |
| --- | --- | --- | --- | --- |
| `--interconnect-tls-ca` | `NERVIX_INTERCONNECT_TLS_CA` | None; required | The trust anchors the node checks its peers' certificates and its own against | Always |
| `--interconnect-tls-cert` | `NERVIX_INTERCONNECT_TLS_CERT` | None; required | The node's certificate, followed by its intermediates | Always |
| `--interconnect-tls-key` | `NERVIX_INTERCONNECT_TLS_KEY` | None; required | The private key of the node's certificate | Always |
| `--client-session-grpc-server-tls-cert` | `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_CERT` | None | The certificate chain the client-session listener presents | When `--client-session-grpc-server-transport-mode` is `https` |
| `--client-session-grpc-server-tls-key` | `NERVIX_CLIENT_SESSION_GRPC_SERVER_TLS_KEY` | None | Its private key | The same |
| `--web-console-tls-cert` | `NERVIX_WEB_CONSOLE_TLS_CERT` | None | The certificate chain the web console's HTTPS listener presents | When the console listens on HTTPS, at `--web-console-https-listen-addr` |
| `--web-console-tls-key` | `NERVIX_WEB_CONSOLE_TLS_KEY` | None | Its private key | The same |
| `--dns-resolver-config` | `NERVIX_DNS_RESOLVER_CONFIG` | `/etc/resolv.conf` | The name servers, search list and options of the node's resolver | Always |
| `--dns-hosts-file` | `NERVIX_DNS_HOSTS_FILE` | `/etc/hosts` | The host entries the resolver answers from before DNS | Always |
| `--storage-keys-file` | `NERVIX_STORAGE_KEYS_FILE` | None | The storage-key document; a reload also reads every secret file the document names | When given |
| `--storage-keys` | `NERVIX_STORAGE_KEYS` | None | The storage-key document itself, fixed until the node restarts; a reload reads every secret file it names | When given |

A default is a path like any other: a node started without `--dns-hosts-file` reads `/etc/hosts`
again on every reload, including the changes a container runtime or network manager made to it. An
option given through its environment variable takes part exactly as one given on the command line.
The path itself is fixed for the life of the process, because the command line and the environment
are: a reload reads what is at the path now, never another path. To read another path, change the
option and restart the node. Two inputs name no file and are fixed for the same reason: the
`--dns-name-server` list, which every reload still applies in place of the resolver configuration's
own name servers, and a storage-key secret given as an environment variable (`{ "env": "<name>" }`).

A file is read whole at each reload, through the links its path follows at that moment. A
directory whose files are replaced by swapping one link, as Kubernetes updates a mounted Secret or
ConfigMap, is therefore read as it is after the swap. A container that mounts a single file
instead, a Docker bind mount of one file or a Kubernetes `subPath` mount, keeps the file it was
given when the container started, and a reload reads that same file again. Mount the directory.

### What A Reload Never Reads

- **The node's directories.** `--node-data-directory` holds the node's stores and resource
  versions, `--node-temp-directory` its temporary files, and, in a diagnostic build,
  `--deadlock-evidence-directory` its deadlock evidence. The node writes them; none is configuration
  it reads again.
- **Every other option.** The node's identity, addresses and settings are fixed until it restarts.
  A cluster parameter changes through `ALTER CLUSTER SET`, and a node capability through a restart,
  as [Rolling Changes](node-settings.md#rolling-changes) describes.
- **Resources.** The certificate a TLS `VHOST` presents comes from a resource version and changes
  through `UPLOAD RESOURCE` and `REBIND RESOURCE`, as [Certificate
  Rotation](resource-versions.md#certificate-rotation) describes. SIGHUP never reloads it.
- **Graph configuration.** Models change through Plexus statements. A file a connector client names
  in its `CONFIG`, such as a CA file, belongs to that client: its connector reads it when the client
  opens, as [Connector Crates And The Connector Contract](connector-contract.md) and the client's
  manual describe.
- **Client processes.** `nervix-cli`, the client libraries and a browser running the console read
  their own files and trust stores when they connect. A SIGHUP to a node changes none of them.

## As The Node Starts

A node reads every one of these files as it starts and checks it as a reload would. The first read
keeps rules of its own:

1. The process registers SIGINT, SIGTERM and SIGHUP before it starts any other thread. From then
   on, SIGHUP can no longer end the process.
2. It reads the certificates of its client-session and web-console HTTPS listeners. A file that is
   missing, unreadable or unusable refuses the start, before the node binds any listener.
3. Its [startup preflight](node-settings.md#the-startup-preflight) loads the resolver from its two
   files, and refuses the start when it cannot.
4. It reads its interconnect credentials and checks them as its peers will. A refusal ends the
   start before the node opens a store or binds its interconnect listener.
5. It reads its storage-key source. This read never refuses the start: a document that cannot be
   read or decoded leaves the node without keys, and a generation whose secret cannot be read is
   adopted as unavailable, as [Replacing The Document](storage-keys.md#replacing-the-document)
   describes.
6. The node's reload owner begins to serve requests. A SIGHUP that arrived while the node started is
   held rather than lost, and the owner serves it with one attempt as soon as it begins.

## Asking For A Reload

Send SIGHUP to the one server process that should read its files, once every file is in place. A
signal reaches only that process: in a cluster, each node reads its files when it is signalled, and
only then. For example:

| Where the node runs | How to signal it |
| --- | --- |
| A host or virtual machine | `kill -HUP <pid>`; under systemd, `ExecReload=/bin/kill -HUP $MAINPID` lets `systemctl reload` send it |
| Docker | `docker kill --signal HUP <container>`; the server is the container's first process |
| Kubernetes | `kubectl exec <pod> -c nervix -- kill -HUP 1`; a cluster the Kubernetes operator manages is signalled by the operator after it renews a node's interconnect certificate |

The signal thread only hands the request to the node's reload owner and never waits for it, so a
reload that reads slowly never holds up a termination signal. Each SIGHUP logs `file reload signal
received; reloading the node's files`. A server built before this contract registers no SIGHUP
handler: the signal ends such a process at once, without its graceful stop, unless it runs as a
container's first process, to which the kernel never delivers a signal it does not handle. The
operator relies on that difference, as [The Kubernetes Operator](#the-kubernetes-operator)
describes.

## Checking Every Input

An attempt reads each file once and checks every input in one round before it changes anything.
Each check is the one the node makes as it starts:

| Input | Passes when |
| --- | --- |
| Interconnect credentials | The key matches the certificate; the certificate names the node's cluster, node and advertised endpoint, is valid by the certificate clock, and reaches an anchor of its own CA file for both TLS roles under the build's algorithms, as [Peer Identity And Authentication](interconnect.md#peer-identity-and-authentication) lists |
| Client session certificate, web console certificate | The certificate file holds a non-empty PEM chain, the key file a PEM private key the outward TLS policy's provider loads, and the key matches the chain's first certificate. Neither the start nor a reload judges the certificate's validity period or the names it covers: the clients do |
| Name resolution | Both files can be read, the configuration names a name server unless `--dns-name-server` replaces them, and every search domain is a valid DNS name, under the node's resolver grammar and limits |
| Storage keys | The document, from its file or inline, and every secret file it names are present, readable and valid, and the set can replace the keys in use: it keeps the scope, the metadata secret and the secret of every generation the node holds, as [Replacing The Document](storage-keys.md#replacing-the-document) lists. A reload is stricter than the start: a secret that is missing or unreadable refuses it |

A file is read whole, whatever its timestamps or size say: a file replaced with one of the same
size and modification time is read as the replacement it is. Every input is checked in the same
round, also after another failed, so one attempt names every input that keeps the set out. A check
only reads and builds a candidate; nothing a node uses changes during the round.

An input whose files hold exactly what the node uses changes nothing when the set is applied, as
[Files That Did Not Change](#files-that-did-not-change) describes. The interconnect credentials,
the listener certificates and the resolver recognize such files by what they hold and judge them no
further. The storage keys check their whole source every time, so a secret file that went missing
refuses a reload even when nothing else changed. The node compares what the files hold, never their
timestamps.

## Applying The Set

When every input passed, the node applies the whole set. When any input failed, it applies nothing:
one failed input keeps every other input as it was too, a certificate that passed its check
included.

The node applies the set from what it read, without opening any file again. A file replaced after
the check is not what the node applies; the next SIGHUP reads it. The interconnect credentials go
first, because they are the only input whose apply can still refuse: the interconnect checks them
once more as it publishes them, against the clock, so a certificate that expired between the check
and the switch is refused there. That refusal leaves every input as it was and is reported like any
other. The others cannot fail once checked: the two listener certificates, the resolver
configuration and the storage keys, in that order. An attempt that has started to apply finishes,
also when a stop arrives, so a set is never half applied.

What the applied set changes:

- **Interconnect credentials.** New connections between nodes authenticate with the new
  credentials. The node retires its outbound connections and dials its peers again, and inbound
  connections authenticated with the earlier credentials end gracefully, as [Connection And
  Credential Lifecycle](interconnect.md#connection-and-credential-lifecycle) describes. New trust
  anchors change the node's trust root: it republishes its prerequisite record and logs
  `published the trust root of the reloaded interconnect credentials`. Until a peer holds the same
  anchors, the connections between the two are refused, as [The Join
  Contract](interconnect.md#the-join-contract) describes.
- **Listener certificates.** Every later handshake of the client-session or console listener
  presents the new certificate. A session or console connection already established keeps the
  certificate it authenticated with.
- **Name resolution.** Every holder of the node's resolver, the ingestors, emitters, interconnect
  and trace export included, resolves through the new configuration from its next lookup on, with
  an empty answer cache. A lookup under way finishes with the configuration it began with, and the
  resolver's concurrency bound and hook budget, which are settings, stay.
- **Storage keys.** The adopted set is replaced. A key or generation the new document leaves out is
  gone at once, and an operation that needs it reports `not_configured`.

## Files That Did Not Change

An input whose files hold what the node uses changes nothing at all. No interconnect connection is
retired and no trust root is published. A listener keeps presenting its certificate. The resolver
keeps its answer cache. The storage keys keep their adoption: no `storage keys adopted` line, and
`nervix_storage_keys_last_adoption_timestamp_seconds` stays, while the mark an earlier refused
reload left, `kept` in `nervix_storage_keys_state`, clears, since the source holds the keys in use
again. An attempt in which no input changed logs `node file reload found no change`.

## What Each Attempt Reports

Every attempt the reload owner starts logs exactly one outcome, naming the node:

| Level | Message | Fields | When |
| --- | --- | --- | --- |
| `info` | `node file reload applied` | `node_id`, `changed` | Every input passed and at least one changed. `changed` names the inputs it changed, in the order it applied them |
| `info` | `node file reload found no change` | `node_id` | Every input passed and none changed |
| `warn` | `node file reload refused; the node keeps every file it had` | `node_id`, `refused` | An input failed its check, or the interconnect refused its credentials as it published them. `refused` names each input that failed with its cause, separated by `; ` |
| `info` | `node file reload abandoned because the node is stopping` | `node_id` | The node's stop was requested while the attempt read its files |

The inputs are named `interconnect credentials`, `client session certificate`, `web console
certificate`, `name resolution` and `storage keys`. Beside the outcome, the signal thread logs each
SIGHUP it receives, the interconnect logs a republished trust root, and the storage keys log each
adoption with how many keys and generations the document defines.

A cause is typed, and names an input by its role. A TLS file is named by its kind, the CA
certificate, the certificate or the private key, with the category of what is wrong with it, such
as a PEM failure, a key that does not match its certificate or a path that does not verify. A
storage-key cause names the document or the key whose secret failed, with its class, and a
malformed document by its line and column. A name-resolution cause names the resolver
configuration or the hosts file by its path, since neither holds a secret. No outcome shows the
bytes read, a secret, an inline document or the path of a TLS or secret file.

A reload has no metric of its own, and a signal no reply. The storage keys count each reload their
own source refused in `nervix_storage_keys_reload_failures_total`, and [Storage
Keys](storage-keys.md#what-a-node-reports) describes their other metrics. A refusal of another input
changes nothing the storage keys report.

## Signals Together And Stopping

The reload owner runs one attempt at a time. Requests made while an attempt runs are served
together by one more attempt, which reads every file after they were made. Any number of signals
during an attempt therefore cost at most one more attempt, and the last signal is always followed by
an attempt that read the files after it. A refused attempt is not tried again: the node waits for
the next SIGHUP.

Once the node's stop was requested, a SIGHUP reloads nothing and logs `file reload signal received
while the node is stopping; reloading nothing`. A stop never waits for an attempt that is still
reading: the node abandons it. A read the operating system keeps blocked, such as one of a named
pipe or of an unresponsive network file system, ends with the process, which exits within its task
grace period as [Process Exit](shutdown.md#process-exit) describes. An attempt that has started to
apply finishes first.

## Verifying What A Node Uses

A quiet log, a mounted Secret or a sent signal does not show which certificate or key a running node
uses. Read it from the node:

- **Interconnect certificate.** The certificate the node presents on its interconnect listener. A TLS
  client can read it without credentials of its own and end the handshake there, as the Kubernetes
  operator does. `DESCRIBE CLUSTER` prints each live node's prerequisites, its `trust root`
  fingerprint among them, so nodes that hold different anchors show different fingerprints.
- **Listener certificates.** The certificate a new TLS connection to the listener receives.
- **Storage keys.** `nervix_storage_keys_state`, which reads `kept` while a refused reload left the
  adopted keys in place, `nervix_storage_keys_last_adoption_timestamp_seconds`, and the `storage
  keys adopted` line with its counts.
- **Every attempt.** Its outcome line, which names the inputs it changed or refused.

## Examples

### Renewing A Certificate

A node's client-session certificate expires next week. The administrator writes the renewed chain
and key over the old files, or into a new directory swapped in with one link, and sends the node
SIGHUP. The node logs `node file reload applied` with `changed=client session certificate`. Sessions
already open keep running, and the next connection receives the renewed certificate. A renewal of
the interconnect certificate under the same CA goes the same way and logs
`changed=interconnect credentials`: the node dials its peers again with the renewed certificate.

### A Mixed Set Is Refused, Corrected And Retried

The administrator installs a node's new interconnect certificate but leaves its old key in place,
and in the same edit points the storage-key document at a secret file that is not there yet. A
renewed web console certificate is installed correctly. On SIGHUP the node logs `node file reload
refused; the node keeps every file it had`, with `refused` naming `interconnect credentials` and
`storage keys` and why. It keeps its previous interconnect credentials and storage keys, and also
keeps presenting its previous console certificate, which passed its check: one failed input keeps
the whole set. `nervix_storage_keys_state` reads `kept`.

Nothing tries again on its own. The administrator installs the matching key and the secret file and
sends SIGHUP once more. The node logs `node file reload applied` with `changed=interconnect
credentials, web console certificate, storage keys`.

### Replacing And Revoking Storage Keys

To add a generation, add it to every node's document and send every node SIGHUP. Each node logs
`storage keys adopted`, and `nervix_storage_keys_last_adoption_timestamp_seconds` moves; the
[rotation](storage-keys.md#rotation) continues only once every node adopted it.

A reload that finds the document missing or invalid, or a secret file it names missing, unreadable
or invalid, refuses the whole reload and keeps the keys in use: deleting a file revokes nothing.
`nervix_storage_keys_state` reads `kept`, and `nervix_storage_keys_reload_failures_total` counts the
refusal under its class. To revoke a key on purpose, remove its entry, or the generation, from a
document that is otherwise valid, check that every other file the reload reads is in place, and
send SIGHUP. Once the reload applies, the key is gone at once, and an operation that needs it
reports `not_configured`.

### A Managed Renewal Across A Cluster

A three-node cluster runs under the Kubernetes operator, and `node-2`'s interconnect certificate is
30 days from expiry. The operator issues a new certificate from the cluster's authority into the
Secret every pod mounts. The kubelet copies the renewed files into each pod on its own schedule, so
the operator waits until the files in `node-2`'s pod match what it wrote, then signals that pod's
server. `node-2` logs `node file reload applied` with `changed=interconnect credentials` and dials
its peers again with the renewed certificate; `node-1` and `node-3` trust it already, since the
authority did not change, and are not signalled. The operator then reads the certificate `node-2`
presents and reports the renewal finished. The pods keep running, and the cluster keeps committing
throughout.

A change of authority takes three rounds over every node instead, as [Peer Identity And
Authentication](interconnect.md#peer-identity-and-authentication) describes: add the new anchor
beside the old one in every node's CA file and signal every node, replace each node's certificate
and key and signal it, then remove the old anchor and signal every node. The first and the last
round change each node's trust root, which `DESCRIBE CLUSTER` shows. Between a node a round has
reached and one it has not, connections are refused until both hold the same anchors, as [The Join
Contract](interconnect.md#the-join-contract) describes, so signal the nodes of a round close
together.

## The Kubernetes Operator

The operator issues every node's interconnect certificate and issues it again 30 days before it
expires. Since the node reads its files only on SIGHUP, the operator finishes each renewal itself,
node by node, on every reconciliation of the cluster:

- **Adoption is read from the node.** The operator reads the certificate each running node presents
  on its interconnect listener. A node that presents the certificate the operator wrote for it is
  current and is never signalled. Writing the Secret, elapsed time or a sent signal never counts as
  adoption.
- **It waits for the projection.** The kubelet copies a changed Secret into each pod on its own
  schedule. Until the public files in the pod, the CA file and the node's certificate, match what
  the operator wrote, it does not signal the node and checks again after 10 seconds. It never reads
  a private key.
- **It signals only a server that handles SIGHUP.** The operator reads which signals the pod's first
  process catches. A server image built before this contract catches no SIGHUP: it reads its
  credentials by itself, and as a container's first process it would drop the signal anyway, so the
  operator does not signal it.
- **One signal per certificate.** The operator records the signal, with the pod and the certificate
  it is for, before it sends `kill -HUP 1`, so a repeated or restarted reconciliation never signals a
  pod for a certificate twice within a minute. A replaced pod reads the renewed files as it starts,
  and a newer certificate starts a new renewal.
- **A refused reload is retried, not hidden.** A node that still presents another certificate a
  minute after its signal has refused or missed the reload. The operator reports it as `NotAdopted`
  and signals it again at most once a minute, so it adopts its certificate once the input the node
  refused is corrected; the node's log names that input.

The server image and the operator form a pair. Upgrade the operator first: an earlier operator never
signals a node, so a node that reads its credentials only on SIGHUP would keep presenting its
previous certificate until its pod restarts. The current operator finishes renewals on server
images of both kinds. Nervix's Docker Build workflow deploys each server image with the operator
and renews a node's certificate in both rollout orders before it moves the two `latest` names, and
only together, as [Deployment Qualification](installation-kubernetes.md#deployment-qualification)
describes. The operator renews only the interconnect credentials it issues. It configures no
session or console HTTPS, no storage keys and no resolver files, so a file an administrator adds to
the pods needs a SIGHUP of its own after every change. [Interconnect
Certificates](installation-kubernetes.md#interconnect-certificates) lists the operator's conditions
and what it needs from the cluster.

## Adding A Node-Local File Input

A new `nervix-server` option that names a file a running node keeps using delivers, in the same
change:

1. **A participant of the reload.** It joins the reload owner's participants with a check and an
   apply. The check reads the file once, whatever its timestamps say, builds a candidate with
   exactly the checks the node makes as it starts, and changes nothing. The apply publishes the
   candidate and cannot fail; an apply that can still refuse goes first, as the interconnect's does,
   and this chapter says why. Files that hold what the node uses change nothing.
2. **One check for the start and the reload.** Both call the same check, so they accept and refuse
   the same files.
3. **A typed, secret-free refusal.** Its cause names the input by its role, never the bytes read, a
   secret or the path of a secret, and the outcome names the participant.
4. **No other reader.** No watcher, poll, timer or retry reads the file. A refused reload waits for
   the next SIGHUP, as [Event-driven waits](data-plane-concurrency.md#event-driven-waits) requires.
5. **Help that says it.** The option's help says that the node reads the file at startup and again
   on each SIGHUP file reload, so the [nervix-server Reference](nervix-server-reference.md) shows it.
6. **Documentation.** Its row in [What A Reload Reads](#what-a-reload-reads), its check in
   [Checking Every Input](#checking-every-input) and its effect in [Applying The
   Set](#applying-the-set); its owning chapter; and the rotation steps of the
   [Docker](installation-docker.md), [Cargo](installation-cargo.md) and
   [Kubernetes](installation-kubernetes.md) guides. When the Kubernetes operator provisions the file,
   its generated startup command, chart and example, and, when it renews it, its renewal.
7. **Evidence.** Owner tests of the check, the apply, an unchanged file and each refusal, and a
   public scenario through a real SIGHUP in `tests/features/cluster/node_file_reload.feature`: the
   file applied, unchanged, and refused beside another input's valid change, then corrected and
   applied.

An option whose file the node never reads again, a directory it writes or an output, is no
participant: its help says when the node reads or writes it, and [What A Reload Never
Reads](#what-a-reload-never-reads) lists it.

## Guarantees, Limits And Evidence

A reload either applies the whole set or none of it, and a stop never leaves a set half applied.
Nothing but the start and SIGHUP reads a node's files. Every attempt that reads them ends in exactly
one outcome line, and no outcome shows a secret. A stop never waits for a read.

The limits are deliberate. A signal has no reply: the outcome is in the node's log, and what a node
uses is read from the node. A listener certificate's validity period and names are judged by its
clients, not by the node. A session or console connection already established keeps the certificate
it authenticated with after a replacement, while the connections between nodes are retired. Paths,
environment variables and every other option stay fixed until the node restarts. A changed resolver
configuration starts with an empty answer cache.

| Evidence | Command | What it establishes | What it does not |
| --- | --- | --- | --- |
| The reload owner's tests | `just test-listener-owners node_file_reload` | Requests made during an attempt are served by one more attempt; a request made before the node serves is held; a stop abandons an attempt still reading and admits no more; an attempt that started to apply finishes | Real files and signals |
| The participants' tests | `just test-listener-owners application::tls`, `just test-storage-keys`, `just test-dns` | A listener presents what it checked only once applied, and never a file read after the check; a Secret-style link swap is read whole; a file replaced with the same size and modification time is read; interconnect files that cannot be read are named by their role; the storage keys' reload rules; the resolver's reload, which reaches every clone only once applied and changes nothing for unchanged files | The reload as one operation |
| Shuttle | `just test-shuttle node_file_reload` | Requests made while an attempt runs cost exactly one more attempt; a stop racing requests and an attempt ends the owner with no apply half done | Anything outside the reload owner |
| Public scenarios | `just test-scenarios --input tests/features/cluster/node_file_reload.feature`, and `tests/features/tools/session_tls.feature` | Through server processes and a real SIGHUP: renewed certificates presented while a session keeps running; an unchanged reload; a refused reload reported on every attempt and applied once corrected; a renewal kept back by a storage-key secret that cannot be read; a certificate that expires between the check and the switch, which keeps every file; a file replaced after its check; SIGINT and SIGTERM ending a node whose reload waits on a named pipe; a signal that reaches only its own member while a three-member cluster keeps committing; the web console certificate; peers following a changed hosts file; the session certificate replaced on one and three nodes | The FIPS build, whose reload runs the same checks through its own module |
| Turmoil | `just test-turmoil-nodes` | A restarted follower trusts a leader that reloaded renewed credentials while another follower is cut off | Real time and real files |
| Chaos | `just chaos suite smoke --image <image>` | `credential-renewal`: an unchanged reload, a renewal from the run's authority, a refused key and its correction, under traffic on the packaged image, as [Credential Renewal](cluster-chaos.md#credential-renewal) describes | The diagnostic image's deadlock evidence, which needs the Deloxide lanes |
| The operator deployment check | The Docker Build workflow's `operator-deployment` jobs | Renewal in both rollout orders on a real operator-managed cluster, a refused reload the operator signals again until the node adopts the corrected certificate, with no pod replaced | Inputs the operator does not provision |

The reload adds no claim about memory ordering across locations and no thread-blocking lock, so
neither Loom nor the Deloxide lanes apply to it.
