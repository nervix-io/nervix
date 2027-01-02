# Licensing

Nervix is one program for everyone. Without a license it runs every base feature it has, such as
clusters of any number of nodes, any number of domains, backups and restores. A license switches on
optional capabilities on top of that. Licensing never limits a base feature: a cluster has only the
technical limits it has without a license.

This page describes licensing as it is today. For a license, write to
[licensing@nervix.io](mailto:licensing@nervix.io).

## Without A License

A cluster without a license runs under the free policy, which is built into Nervix:

- Every optional capability is disabled.
- Nodes, domains and every other base feature have no licensing limit.
- The cluster never contacts the licensing service and sends nothing about itself to anyone,
  including after a restart.

`DESCRIBE LICENSE` on any node shows `mode: free` and the state of every capability.

## What A License Adds

A license enables optional capabilities. `DESCRIBE LICENSE` lists every capability the running
Nervix knows, each `enabled`, `disabled`, or `permitted until` the end of a removal grace period.
There are eight today:

- `storage.encryption` permits Nervix to protect the state it stores. No storage feature reads it
  yet, so today it changes only what `DESCRIBE LICENSE` shows. A license that enables it permits it
  on every node; without a license it is disabled.
- `storage.encryption.vault`, `storage.encryption.aws_kms`, `storage.encryption.google_kms` and
  `storage.encryption.azure_key_vault` each permit storage encryption to keep its wrapping keys in
  one external key provider: HashiCorp Vault, AWS KMS, Google Cloud KMS or Azure Key Vault. They
  are add-ons to `storage.encryption`, and a license grants each one on its own, so a plan can
  include Vault without Azure Key Vault. The node's own local keys need no add-on. No storage
  feature reads them yet either, and without a license they are disabled.
- `audit.log` permits Nervix to collect audit events and read retained audit history directly. No
  audit feature reads it yet, so today it changes only what `DESCRIBE LICENSE` shows; without a
  license or when omitted it is disabled.
- `audit.log.streaming` permits Nervix to send copies of audit events to external destinations
  beside `audit.log`. Sending copies requires both `audit.log` and `audit.log.streaming` at once:
  `audit.log.streaming` on its own authorizes no export, and withdrawing `audit.log.streaming`
  alone leaves collection and direct history reads permitted. No audit feature reads it yet either,
  and without a license or when omitted it is disabled.
- `licensing.dummy` changes nothing: a license that enables it shows that the cluster received and
  verified a decision from the licensing service.

Protecting state with an external provider's keys needs `storage.encryption` and that provider's
add-on together. Reading protected state needs the provider whose key protected it, even after new
writes have moved to another provider; writing needs the provider selected now; and both need the
provider that protects the [metadata secret](storage-keys.md#the-metadata-authority). A provider
counts once however many of these it serves. The cluster judges such a use from one committed
licensing policy, with no call to the licensing service: it is permitted while all of them are, and
only until the earliest end of a removal grace among them. A grant permits a provider's use; it
supplies no key. Audit logging follows the same rule from one committed policy cut: collection and
direct history reads need `audit.log` alone, while external streaming needs both `audit.log` and
`audit.log.streaming` and ends at the earliest effective deadline among them.

When a later decision takes `storage.encryption`, one of the four external key providers,
`audit.log` or `audit.log.streaming` away, because the plan changed or the license ended, was
suspended, revoked, transferred or released, the cluster keeps that capability permitted for the
capability removal grace the license states. The grace starts when the cluster receives that
decision, and `DESCRIBE LICENSE` shows, for example,
`capability storage.encryption.vault: permitted until` or
`capability audit.log.streaming: permitted until` its end on every node. Each capability keeps
its own grace: taking one away changes no other, and a later decision that takes another
capability away starts that capability's grace without moving one already running. A refresh, a
restart or a leader change never moves an end; only the licensing service can extend it. A decision
that enables the capability again ends its grace at once, and a grace of zero takes the capability
away at once. A lost connection to the licensing service never takes a capability away by itself:
the grace starts only once the decision that removes it arrives. When an ephemeral activation
expires, every capability ends with it, including one still under a grace. Removing
`licensing.dummy` takes effect at once.

A license may also limit how much an enabled capability is used. Such a limit never applies to a
base feature, and lowering it below the current use comes with the grace period the license
states. No current capability has such a limit.

## Persistent And Ephemeral Activations

A cluster uses a license by activating it. The license states how many clusters may hold each kind
of activation at once.

- **Persistent** activation is for clusters that keep running, such as production. It lasts as
  long as the license is valid.
- **Ephemeral** activation is for development, continuous integration, testing and other short-lived
  clusters. It enables the same capabilities as a persistent one for a fixed lifetime, counted from
  the activation. When the lifetime ends, Nervix starts a graceful stop and refuses new starts.
  Any stop still in progress is forced 60 seconds after expiry in the cluster's committed
  licensing time. Your data and administrative access remain available. You can back up the
  data or restore it into a stopped domain. `RESTORE ... RESUME` requires an open stop gate.
  Activating again lifts the gate, and the stopped domains then wait for an explicit `START`.

```plexus
ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-ABCDEFG2-your-secret';
ACTIVATE LICENSE EPHEMERAL WITH KEY 'NVXK-ABCDEFG2-your-secret';
```

If you lose an activation's reply, retrying that command with the same execution reference reports
whether the original activation succeeded. If you released the license in the meantime, the retry
leaves it released. A new activation uses a new execution reference.

## Staying Licensed

A licensed cluster's leader talks to the licensing service at `https://licensing.nervix.io`, the
address built into Nervix, over HTTPS. Every decision the service sends is signed, and the cluster
verifies it against the trust built into its release before applying it.

- The cluster refreshes its license on the schedule the license states, and the service notifies
  it of changes as they happen.
- When the service cannot be reached, the cluster keeps working. Once refreshes are overdue,
  `DESCRIBE LICENSE`, the licensing metrics and a warning notice say so. After the offline allowance
  the license states, the license lapses into a freeze: existing work keeps running under the last
  verified decision, and a capability may not take on new uses. Base features are not affected,
  and no current capability tracks its uses, so today a freeze refuses nothing. A successful
  refresh ends the freeze.
- When the license ends, or is suspended, revoked, transferred or released, the cluster returns to
  the free policy, keeping a removed capability permitted for its removal grace.

Licensing stops processing only when an ephemeral activation's lifetime ends, and it never removes a
node, a domain or data. When an ephemeral activation's lifetime ends, every capability ends with it,
a removal grace included.

## Statements

| Statement | What it does |
| --- | --- |
| `ACTIVATE LICENSE PERSISTENT WITH KEY '…'` | Activates a license persistently. |
| `ACTIVATE LICENSE EPHEMERAL WITH KEY '…'` | Activates a license for a fixed lifetime. |
| `REFRESH LICENSE` | Asks the licensing service for a current decision now. |
| `RELEASE LICENSE` | Gives the activation back and returns the cluster to the free policy. It returns once the cluster has recorded the release and tells the service afterwards, so an outage of the service does not hold it up, unless a key rotation is still in progress. |
| `ROTATE LICENSE CLUSTER KEY` | Replaces the key that identifies the cluster to the service. |
| `DESCRIBE LICENSE` | Shows the mode, policy, decision, capabilities and active transitions on the node you ask. |

Every statement runs without a selected domain. If the cluster's leader changes while a statement
runs, or cannot confirm that it still leads, the statement does not fail: the client repeats it and
it completes once. A new leader first catches up with everything its predecessor stored, so a
repeated statement finds what it already changed.
[Cluster Licensing](node-settings.md#cluster-licensing) describes each statement in detail.
[Licensing Metrics](metrics-and-observability.md#licensing-metrics) explains what you can watch.
[Licensing Architecture](licensing-architecture.md) explains how Nervix makes and enforces the
policy, and [Shared Licensing Protocol](licensing-protocol.md) describes the signed documents.
