# Storage Keys

Storage encryption needs keys, and Nervix never keeps them. Each node reads them from a key
document the operator provides: single keys, dictionary entries and derivation roots, each with
immutable generations and one active generation for new writes, and a separate metadata secret.
Nodes given the same document derive the same keys and lookup tokens, so any node can read what
another wrote. A missing or broken document never stops a node: it runs without the keys and
reports why.

This chapter owns the key document, how a node receives and replaces it, the derivation input,
the metadata authority, what a node reports about its keys and what is never stored.
[Cryptography](cryptography.md#symmetric-encryption-and-storage-keys) owns the algorithms
underneath.

## The Key Document

The document is one JSON object:

```json
{
  "scope": "acme-prod",
  "metadata": { "secret": { "file": "/etc/nervix/keys/metadata" } },
  "single": {
    "archive": {
      "active": "2026-12",
      "generations": {
        "2026-06": { "secret": { "file": "/etc/nervix/keys/archive-2026-06" } },
        "2026-12": { "secret": { "file": "/etc/nervix/keys/archive-2026-12" } }
      }
    }
  },
  "dictionary": {
    "billing-default": {
      "active": "v1",
      "generations": { "v1": { "secret": { "env": "NERVIX_KEY_BILLING_V1" } } }
    }
  },
  "roots": {
    "customers": {
      "active": "r1",
      "generations": { "r1": { "secret": { "file": "/etc/nervix/keys/customers-r1" } } }
    }
  }
}
```

| Member | Meaning |
| --- | --- |
| `scope` | Required. The name that ties every derived key, lookup token and generation identity to one deployment ([The Scope](#the-scope)). |
| `metadata` | The metadata authority's secret ([The Metadata Authority](#the-metadata-authority)). Without it, nothing that needs a lookup token, a private header or a generation identity can be written or read. |
| `single` | Named wrapping keys: a domain selects one by name. |
| `dictionary` | Entries selected by their logical name, such as `billing-default`. |
| `roots` | Derivation roots: each derives a separate wrapping key for every typed selector. |

Every key has `generations`, at least one, and names its `active` generation, which new writes
use. Earlier generations stay readable while the document lists them. A generation is immutable:
its secret never changes, and a replacement that changes it is refused
([Replacing The Document](#replacing-the-document)).

Each secret is 32 random bytes written as standard base64, and appears in one of three forms:

| Form | Where the secret is |
| --- | --- |
| `{ "file": "<path>" }` | A file holding the base64 text, optionally followed by one line ending. The file is re-read when it changes. |
| `{ "env": "<name>" }` | An environment variable holding the base64 text, read from the node's environment, which is fixed when the process starts. |
| `{ "base64": "<text>" }` | The secret written inline. Anyone who can read the document reads the secret. |

`openssl rand -base64 32` writes a valid secret file. Names (the scope, keys, entries, roots and
generations) are 1 to 255 bytes of UTF-8 without control characters, compared exactly. A name
appears once in its section, and every member not listed here is refused.

## Giving A Node Its Keys

| Option | Environment | Meaning |
| --- | --- | --- |
| `--storage-keys-file <path>` | `NERVIX_STORAGE_KEYS_FILE` | The document file. The node re-reads it, and the secret files it names, when they change. |
| `--storage-keys <json>` | `NERVIX_STORAGE_KEYS` | The document itself, fixed until the node restarts. |

The two options exclude each other. A node given neither runs without storage keys. Give every
node the same document: nodes that derive or read each other's data must agree on the scope, every
generation's secret and the metadata secret.

Prefer the file. A command-line argument or environment value can be visible to other processes
of the same host, and an inline secret is visible to whoever reads the document. On Kubernetes,
mount the document and its secret files from a Secret:

```yaml
volumes:
  - name: storage-keys
    secret:
      secretName: nervix-storage-keys
containers:
  - name: nervix
    args: ["--storage-keys-file", "/etc/nervix/keys/keys.json"]
    volumeMounts:
      - name: storage-keys
        mountPath: /etc/nervix/keys
        readOnly: true
```

Keys can be given to a node at any time, before or after a restore: a restored cluster reads its
data once its nodes have the document the data was written under, with no import of keys.

## Reading Changes

A node with a document file watches the directories that hold it and its secret files, through the
operating system's file notifications (inotify on Linux, FSEvents on macOS). Watching the
directory, not the file, sees an atomic replacement, such as the directory swap with which
Kubernetes updates a mounted Secret. A notification only wakes a check. The node also checks every
`storage-keys-reload-interval` (default 10 s), which covers a lost notification and a filesystem
without them.

A check first compares each watched file's identity, size and modification and change times with
the previous check, and reads the files only when something changed. It saves what it observed
before reading so the next check can see a replacement that arrives during the read. Writing a
replacement to a sibling file and renaming it over the original lets a check see a complete
document.

## Replacing The Document

A check adopts a valid document whole, refuses a malformed one whole, and drops what a source that
went away supplied:

| The check finds | The node |
| --- | --- |
| A valid document | Adopts it. A key or generation it leaves out is gone at once: an operation that needs it reports `not_configured`. |
| A document that is not valid JSON, is half written, breaks a rule of this chapter or exceeds a bound | Refuses it and keeps the adopted keys, reporting `invalid_material`. |
| A valid document that changes the scope, the metadata secret or the secret of a generation the node holds | Refuses it whole and keeps the adopted keys, reporting `invalid_material`. |
| A generation's secret file holding something that is not a 32-byte base64 secret | Keeps the secret it holds for that generation, which is still correct since a generation never changes; a generation it never held reports `invalid_material`. |
| A generation's secret missing or unreadable | Drops that generation: operations that need it report `source_unreachable`, or `access_denied` when reading was refused. Everything else keeps working. |
| The document missing or unreadable | Drops every key it supplied: operations report `source_unreachable` or `access_denied`. |

A drop is adopted only when the next check sees the same loss, so the instant of an atomic
replacement never drops keys. Deleting the document, or a secret file, revokes its keys within one
`storage-keys-reload-interval` or the next notification after it. A brief unmount longer than one
check makes the keys unavailable until the files return.

A node that starts without a usable document runs without keys, reports why, and adopts the
document as soon as a check finds it valid. Nothing is remembered across restarts, so a changed
generation is only detected while a node runs; across a restart, a wrong secret fails the integrity
check of every data key wrapped under the right one.

## Rotation

Rotation is staged so that every node can read what any node writes:

1. Add the new generation to every node's document, keeping the active one. Wait until every node
   reports the adoption.
2. Make the new generation active on every node. New writes use it; data written under earlier
   generations stays readable.
3. Remove an earlier generation only when no data written under it remains.

The metadata secret has no generations: it names historical data and locates it, so changing it
makes earlier lookups and headers unreadable.

## The Scope

The scope is part of every derivation, so two deployments with different scopes get unrelated keys
even if they share a root, and a staging copy of a production document does not read production
data. Keep one scope for one deployment's data for as long as the data exists. A cluster restored
under another cluster name reads its data when given the same document, scope included. Changing
the scope is a key change: data written under the old scope cannot be read under the new one, and a
running node refuses a replacement that changes it.

## The Metadata Authority

The metadata secret derives, each with its own purpose and within the scope:

- the key of full-width HMAC-SHA-256 lookup tokens, which locate stored records by their typed
  identity without revealing it;
- one AES-256-GCM key per protected object's private header, derived from a fresh 128-bit object
  identity, so no two objects share a key and no nonce space is shared across nodes or restored
  copies;
- the opaque 32-byte identity of each configured generation, which stored headers record to name
  the generation that wrapped their data key. Every node with the same document computes the same
  identity after any restart, and it reveals no key or generation name.

## Keys And Data Keys

Protected data is sealed under a fresh data key, and the data key is wrapped under a key-encryption
key with AES-256 key wrapping: the active generation of a single key or dictionary entry, or, for a
root, the key the root's active generation derives for the data's typed selector. The wrapped data
key and its generation identity are stored beside the data. Reading it unwraps the data key under
the generation the identity names, which must belong to the key the data selects.

| Failure | Meaning |
| --- | --- |
| `no_key_source` | The node was given no key document. |
| `not_configured` | The adopted document does not define the key, or the generation the data names. |
| `source_unreachable` | The document or the generation's secret is missing or cannot be read. |
| `access_denied` | Reading the document or secret was refused. |
| `invalid_material` | The document or secret holds no valid material and the node holds none for it. |

A wrapped key that fails its integrity check under the named generation is refused separately: it
was not wrapped under that secret.

## The Derivation Input

Derivation is NIST SP 800-108 in counter mode with HMAC-SHA-256 and a 32-bit counter placed before
the fixed input. The fixed input is:

```text
"nervix storage keys" || 0x00 || purpose || len8(scope) || scope || context || L
```

`L` is the derived width in bits as four big-endian bytes, and `len8` one length byte. The purpose
byte selects the context's layout:

| Purpose | Byte | Context |
| --- | --- | --- |
| Wrapping key of a root | 1 | `len8(root) root len8(generation) generation selector` |
| Lookup-token key | 2 | empty |
| Private-header key | 3 | the 16-byte object identity |
| Generation identity | 4 | `kind len8(key) key len8(generation) generation`, kind 1 single, 2 dictionary, 3 root |

A selector is a count byte followed by its components in order; each component is `len8(field)
field`, a type byte, and the value: text (1) and bytes (2) as a two-byte big-endian length and the
bytes, a signed (3) or unsigned (4) 64-bit integer as eight big-endian bytes, a boolean (5) as one
byte. A selector has 1 to 255 components and at most 4096 encoded bytes. Every part has a fixed
width or carries its length, so two different inputs never encode to the same bytes, and the same
selector, scope, purpose and generation derive the same key on every node.

## Bounds

| Bound | Value |
| --- | --- |
| `storage-keys-max-document-bytes` | 16 MiB by default: a larger document is refused before it is parsed. |
| `storage-keys-max-entries` | 100,000 by default: the most secrets a document names, every generation and the metadata secret. |
| A secret | Exactly 32 bytes; a secret file is read up to 47 bytes. |
| A name | 1 to 255 bytes. |
| A selector | 1 to 255 components and at most 4096 encoded bytes. |

The two settings are node capabilities ([Node Settings](node-settings.md#the-servers-settings)).
The secret, name and selector bounds are fixed by the formats above, identical on every node.

## What A Node Reports

The `starting nervix server` line names the source: `file <path>`, `inline (redacted)` or `none`.
Each adoption is logged at `info` with how many single keys, dictionary entries, roots and
generations the document defines and how many generations are unavailable, and each unavailable
generation is logged as a warning with its class. A refused replacement or an unavailable source is
logged once as a warning until something changes, naming the file and, for a malformed document,
the line and column, never the document's text.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `nervix_storage_keys_state` | `state`: `no_source`, `adopted`, `kept`, `unavailable` | 1 for what the source provides now; `kept` is an adopted document after a refused replacement. |
| `nervix_storage_keys_entries` | `kind`: `single`, `dictionary`, `root` | Keys of each kind the adopted document defines. |
| `nervix_storage_keys_generations` | `availability`: `available`, `unavailable` | Generations of the adopted document by whether their secret is available. |
| `nervix_storage_keys_reload_failures_total` | `class`: `invalid_material`, `source_unreachable`, `access_denied` | Checks that did not adopt a replacement. |
| `nervix_storage_keys_last_adoption_timestamp_seconds` | none | When the node last adopted a document, as Unix seconds. |

No key name is a metric label. Each node's availability in cluster diagnostics belongs to a later
part of storage encryption.

## What Is Never Stored

No storage key, derived key, data key in the clear or metadata secret is written to Nervix storage,
its logs, its metrics, its diagnostics or its backups. A node holds the secrets of its adopted
document in memory, clears each one when the last view of the document that holds it is dropped,
and clears the buffers it decoded secrets from. Copies outside Nervix's control remain: the
operating system's page cache of a secret file, the environment block of an `env` secret, and the
command line or environment of an inline document.
