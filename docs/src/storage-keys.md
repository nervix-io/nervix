# Storage Keys

Storage encryption needs keys, and Nervix never keeps them. Each node reads them from a key
document the operator provides: single keys, dictionary entries and derivation roots, each with
immutable generations and one active generation for new writes, and a separate metadata secret.
Nodes given the same document derive the same keys and lookup tokens, so any node can read what
another wrote. A missing or broken document never stops a node: it runs without the keys and
reports why.

This chapter owns the key document, how a node receives and replaces it, the derivation input,
the metadata authority, the offline preparation of a wrapped metadata secret, what a node reports
about its keys and what is never stored.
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

## Protecting The Metadata Secret

The metadata secret can be kept wrapped, encrypted under a separate wrapping key, instead of in the
clear. The wrapping key is a local key, a Google Cloud KMS CryptoKey or an Azure Key Vault key.
`nervix-cli storage-keys metadata` prepares such a wrapped document offline, before any cluster
exists. It needs no node, cluster session, activation or license. It reads nothing but its
configuration, the wrapping key's source and its input. A Cloud KMS key needs network access to
Cloud KMS and, for the workload's own token, its metadata server. An Azure Key Vault key needs
network access to the vault and a Microsoft Entra identity allowed to use the configured key.

| Command | What it does |
| --- | --- |
| `generate` | Draws a fresh 32-byte secret from AWS-LC's secure random generator and writes it wrapped. |
| `wrap --input-file <path>` | Wraps an existing secret read from a file in the metadata secret file's form: the standard base64 of its 32 bytes, optionally followed by one line ending. The file can be a pipe. |
| `rewrap --input <document>` | Opens a wrapped document through the key it names and wraps the exact same secret, for the same scope, under another key. |

```bash
nervix-cli storage-keys metadata generate --config providers.json --provider site --key metadata --output metadata.json
nervix-cli storage-keys metadata wrap --config providers.json --provider site --key metadata --input-file metadata.secret --output metadata.json
nervix-cli storage-keys metadata rewrap --config providers.json --input metadata.json --provider site --key metadata-2027 --output next.json
nervix-cli storage-keys metadata generate --config providers.json --provider analytics-google --key projects/acme/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9 --output metadata.json
nervix-cli storage-keys metadata rewrap --config providers.json --input metadata.json --provider analytics-google --key projects/acme/locations/europe-west3/keyRings/production/cryptoKeys/ledger-b9 --output next.json
```

Each command also takes `--replace` ([Writing The Output](#writing-the-output)). Rewrapping keeps the
secret and the scope, so every lookup token, private header and generation identity stays as it
was. A different secret or scope is a change of the metadata secret, which makes earlier lookups and
headers unreadable ([Rotation](#rotation)), never a rewrap.

### The Providers Configuration

`--config` names one JSON object: the deployment's scope and the providers whose keys may wrap its
metadata secret.

```json
{
  "scope": "acme-prod",
  "providers": {
    "site": {
      "kind": "local",
      "keys": {
        "metadata": { "secret": { "file": "/etc/nervix/wrapping/metadata" } },
        "metadata-2027": { "secret": { "file": "/etc/nervix/wrapping/metadata-2027" } }
      }
    },
    "analytics-google": {
      "kind": "google_cloud_kms",
      "endpoint": "https://cloudkms.googleapis.com",
      "project": "acme",
      "credentials": { "metadata": {} },
      "timeout_ms": 30000,
      "attempts": 3,
      "retry_delay_ms": 1000
    }
  }
}
```

| Member | Meaning |
| --- | --- |
| `scope` | Required. The deployment's scope, as its key document names it. Every document a command writes is bound to it, and `rewrap` refuses a document of another scope. |
| `providers` | Each provider by name, with its `kind`. A provider of a kind this build does not support is refused by name, whatever else the configuration holds. |
| `kind` | `local` for keys held in local files or other key-document secret sources. `google_cloud_kms` for Cloud KMS CryptoKeys of one project ([Google Cloud KMS Keys](#google-cloud-kms-keys)). `azure_key_vault` for keys already provisioned in Azure Key Vault ([Azure Key Vault](#azure-key-vault)). |
| `keys` | A local provider's wrapping keys by name, at least one, each with its `secret` in one of the key document's three forms. An Azure Key Vault provider maps each of its key names to the key's name in the vault ([Azure Key Vault](#azure-key-vault)). A Google Cloud KMS provider declares none: `--key` names the CryptoKey. |
| `endpoint` | Required for `google_cloud_kms`. The Cloud KMS gRPC endpoint, an `https` origin with no path, such as `https://cloudkms.googleapis.com` or a regional endpoint. |
| `project` | Required for `google_cloud_kms`. The Google Cloud project ID every key the provider names must belong to. |
| `credentials` | Required for `google_cloud_kms`. `{"metadata": {}}` for the workload's own service account from the metadata server, with an optional `endpoint` origin, or `{"access_token": {"file": "<path>"}}` or `{"access_token": {"env": "<variable>"}}` for a short-lived access token. |
| `ca_file` | Optional for `google_cloud_kms`. A PEM file of certificate authorities the endpoint's certificate may chain to, beside the bundled public roots. |
| `timeout_ms`, `attempts`, `retry_delay_ms` | Required for `google_cloud_kms`. How long one request may take, dialling and its token request included; how many times one operation is tried while its failures are transient, at least 1; and how long to wait before each further attempt. |

A local wrapping key is 32 random bytes written as standard base64, like every secret of the key
document; `openssl rand -base64 32` writes one. The configuration follows the key document's rules
for names, duplicates and unknown members, and its `storage-keys-max-document-bytes` and
`storage-keys-max-entries` bounds at their defaults, counting each key as an entry. Keep a wrapping
key apart from the documents it wraps: whoever reads both reads the secret.

### Google Cloud KMS Keys

A `google_cloud_kms` provider wraps the metadata secret under a symmetric
`GOOGLE_SYMMETRIC_ENCRYPTION` CryptoKey that already exists: Nervix creates, rotates and manages no
key. `--key` names the CryptoKey by its full resource name,
`projects/PROJECT/locations/LOCATION/keyRings/KEY_RING/cryptoKeys/KEY`, and the key must belong to the
provider's `project`. A short name, an alias, a version's name or a key of another project is refused
before any request is sent, so the document always names the whole resource and one provider never
reaches another project's keys.

`generate` draws the 32-byte secret from AWS-LC, as for a local key, and sends it to Cloud KMS
Encrypt; `wrap` sends the secret it read. Encrypt answers with the exact ciphertext and the
CryptoKeyVersion it used, the key's primary version at that moment. The document keeps both.
Opening sends the ciphertext to Decrypt under the CryptoKey, never a version: Cloud KMS finds the
version that wrapped it, so a document still opens after the primary version changed, as long as
its version is enabled. Both requests carry the canonical encoding of the document's scope and
authority as additional authenticated data, so a ciphertext opens only for the scope and key it was
wrapped for; changing either makes Decrypt refuse it. The secret is cleared from every buffer Nervix
holds; the copy inside an Encrypt request is freed by the gRPC stack without being cleared.

Every request carries the CRC32C of its plaintext or ciphertext and of its additional authenticated
data, and every answer is checked as [Cloud KMS's data integrity
guidelines](https://cloud.google.com/kms/docs/data-integrity-guidelines) ask: Encrypt must confirm
both checksums it received and carry the ciphertext's checksum, Decrypt the plaintext's, and each
checksum must match. CRC32C detects damage between the CLI and Cloud KMS; it authenticates nothing.
Encrypt's answer must also name a version of the key asked for and report the `SOFTWARE`, `HSM` or
`HSM_SINGLE_TENANT` protection of a `GOOGLE_SYMMETRIC_ENCRYPTION` key; an external key is refused.

The CLI resolves the endpoint and the metadata server through its own resolver, configured by its
`--dns-*` options, and negotiates TLS within the boundary's default outward policy, trusting the
bundled public roots and the provider's `ca_file`. Every request carries an OAuth 2.0 access token
for the `cloudkms` scope: the workload's own, which the metadata server of a Compute Engine VM or of
GKE with Workload Identity issues and renews, or a short-lived token the operator obtained, such as
by impersonating a service account. A provider never uses a service account key: metadata
credentials are refused while `GOOGLE_APPLICATION_CREDENTIALS` names one. The token never appears in
what a command prints, its errors or a document.

A request that ends unavailable, out of quota, past its `timeout_ms`, internally failed or aborted,
whose token endpoint cannot be reached, or whose answer fails a checksum, is tried again after
`retry_delay_ms`, up to `attempts` times in all. Every other answer ends the operation at once:

| Cloud KMS answers | The operation is refused as |
| --- | --- |
| `PERMISSION_DENIED`, `UNAUTHENTICATED` (an expired or unknown token) or `FAILED_PRECONDITION` (a disabled or destroyed version) | `access_denied` |
| `NOT_FOUND` | `not_configured` |
| Decrypt `INVALID_ARGUMENT` | the wrapped secret did not open: another key wrapped it, or it was altered |
| Encrypt `INVALID_ARGUMENT`, an external key, or another code | `invalid_material` |
| A transient failure on every attempt | `source_unreachable` |
| An answer whose checksums stay wrong on every attempt, that lacks a verification or a checksum, or that names another key's version | the key service's answer failed its integrity checks |
### Azure Key Vault

An Azure provider maps each Nervix key name to an existing RSA key in one Azure Key Vault. In this
example `metadata` is the name passed to the CLI and `recovery-wrap` is the name in the vault.

```json
{
  "scope": "acme-prod",
  "providers": {
    "enterprise-azure": {
      "kind": "azure_key_vault",
      "vault": "https://example-vault.vault.azure.net",
      "tenant": "b006cc57-2052-4c09-8d66-63d271fe7703",
      "identity": { "kind": "managed_identity" },
      "keys": { "metadata": "recovery-wrap" }
    }
  }
}
```

- `vault` is the trusted HTTPS origin. Nervix checks the TLS certificate and the tenant named in
  the vault's authentication challenge before sending credentials or key material. To trust a
  private CA for that vault, name its PEM file in `ca_file`. Remote provisioning follows the CLI's
  `--dns-resolver-config`, `--dns-hosts-file` and `--dns-name-server` options.
- `tenant` is the Microsoft Entra tenant ID. A system-assigned managed identity needs only
  `{"kind":"managed_identity"}`. For a user-assigned managed identity, add its `client_id`.
  A federated workload identity uses `{"kind":"workload_identity","client_id":"<client ID>"}`
  and its projected `AZURE_FEDERATED_TOKEN_FILE`. You can name the projected file in
  `token_file` in the identity declaration. The identity client reads the current assertion
  when it needs a new token.
- A writer needs permission to get the active key version and to call `wrapKey`. An identity
  that only opens earlier Azure documents needs `unwrapKey` on the recorded versions. It
  does not need permission to discover the active version. No encryption, decryption or
  key-administration permission is needed. Configure these permissions at the vault or key
  using [Azure Key Vault roles](https://learn.microsoft.com/en-us/azure/key-vault/general/rbac-guide).

```bash
nervix-cli storage-keys metadata generate --config providers.json --provider enterprise-azure --key metadata --output metadata.json
nervix-cli storage-keys metadata wrap --config providers.json --provider enterprise-azure --key metadata --input-file metadata.secret --output protected.json
nervix-cli storage-keys metadata rewrap --config providers.json --input protected.json --provider enterprise-azure --key metadata --output next.json
```

Nervix uses `RSA-OAEP-256` with the vault's dedicated wrap and unwrap operations. Rotating the
key in Azure selects the new active version for future writes. Each earlier document still
names its original version. Keep that version available until the documents that need it have
been rewrapped. A configuration can list local and Azure providers together, so either can be
the source or destination of a rewrap. [Azure key rotation](https://learn.microsoft.com/en-us/azure/key-vault/keys/how-to-configure-key-rotation)

Each Azure HTTP exchange has a ten-second deadline, including its response. The vault response
and projected assertion each have a 16 KiB limit, and the configured CA file has a 64 KiB limit.

### The Wrapped Document

```json
{
  "scope": "acme-prod",
  "authority": {
    "kind": "local",
    "provider": "site",
    "key": "metadata",
    "algorithm": "aes-256-kw"
  },
  "wrapped": "<base64>",
  "binding": "<base64>"
}
```

| Member | Meaning |
| --- | --- |
| `scope` | The deployment's scope. |
| `authority` | The provider kind, logical provider and key names, and algorithm. A local key uses AES-256 key wrapping, NIST SP 800-38F KW (`aes-256-kw`), whose integrity check refuses what another key wrapped. A Cloud KMS authority names the CryptoKey's full resource name as `key` and the algorithm `google-symmetric-encryption`. An Azure authority also records its `tenant` and the exact versioned key identifier (`kid`) returned by the vault. |
| `wrapped` | The wrapped secret as standard base64: 1 to 8192 opaque bytes. Local wrapping produces 40 bytes. A Cloud KMS key keeps the exact ciphertext Encrypt answered with, and Azure wrapping the RSA ciphertext bytes returned by the vault. |
| `version` | For a Cloud KMS key only, which always has one: the full name of the CryptoKeyVersion Encrypt reported it used, a version of the document's key. Refused for every other kind; an Azure authority names its version in its `kid`. |
| `binding` | 32 bytes derived from the secret over the scope, the authority and any `version`, with a purpose of their own ([The Derivation Input](#the-derivation-input)). |

Opening a document unwraps its secret through the key it names and derives the binding again. A
document whose scope, authority or version was edited, or whose wrapped secret was exchanged, is
refused, and so is a key that did not wrap it, even under the name of one that did. The document holds nothing
secret: the wrapped secret opens only through its key, and the binding reveals no more of the secret
than a generation identity does. A document is at most 16 KiB, and every member it does not list is
refused.

For an Azure document, the logical provider and key names resolve through the operator's
configuration. The recorded tenant, vault and key name must match that configuration before
Nervix sends a request. Only the key version comes from the document. The destination and its
trust material come from the configuration. The binding covers the tenant and the entire key
identifier, along with the other authority members.

### Writing The Output

A command publishes its document only once the document is complete, in one step. It writes a new
file with mode `0600` beside the output under a fresh random name, synchronizes it, gives it the
output's name, and synchronizes the directory. An output that already exists is refused before any
key is read unless `--replace` is given, and without `--replace` a file that takes the output's
name in the meantime is never overwritten either. With `--replace`, the new document takes the old
one's place at once, so a reader sees one or the other. A command that fails, or that Ctrl-C
cancels before its document is complete, leaves the output as it was and removes its staged file.
The CLI exits with status `0` once the document is published, `1` when it refused or failed, and
`130` when Ctrl-C cancelled it.

| Refused | When |
| --- | --- |
| The output | It exists without `--replace`, its directory does not exist, or it names a directory. |
| The configuration | It cannot be read, is not valid, exceeds a bound or declares an unsupported kind. |
| The key | Its provider or name is not declared, or its secret is `source_unreachable`, `access_denied` or `invalid_material`, as a key document's would be. A Cloud KMS key that is not a CryptoKey's full resource name or belongs to another project than its provider's, before any request; one Cloud KMS refuses, as [Google Cloud KMS Keys](#google-cloud-kms-keys) lists. |
| The secret file of `wrap` | It cannot be read, or does not hold the base64 of exactly 32 bytes. |
| The document of `rewrap` | It is not a valid document, is of another scope than the configuration, names a key the configuration does not declare or that did not wrap it, or fails its binding. |

The secret never appears in what a command prints, its errors or a temporary file: a refused secret
file is described only by the position where it went wrong, never by its characters. The CLI holds
the secret in memory only while the command runs and clears it when it drops it.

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
| Binding of a wrapped metadata document | 5 | `kind len8(provider) provider len8(key) key algorithm`, followed by the authority-specific fields. Local kind 1 uses algorithm 1 (`aes-256-kw`) and Google Cloud KMS kind 4 algorithm 1 (`google-symmetric-encryption`); neither adds fields. Azure kind 5 uses algorithm 1 (`RSA-OAEP-256`) and adds the 16-byte tenant UUID followed by the exact versioned key identifier in the remaining bytes. A kind that reports a key version, Google Cloud KMS, then adds `len16(version) version` |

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
| A wrapped metadata document | At most 16 KiB, read up to one byte more; its wrapped secret 1 to 8192 bytes and its key version at most 294 bytes. |

The two settings are node capabilities ([Node Settings](node-settings.md#the-servers-settings));
the offline commands read a providers configuration within their defaults. The secret, name,
selector and wrapped document bounds are fixed by the formats above, identical on every node and
every command. A wrapped secret's bound sits above the longest ciphertext any planned key service
documents for a 32-byte secret.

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
its logs, its metrics, its diagnostics or its backups, and the offline commands write only the
wrapped document. A node holds the secrets of its adopted
document in memory, clears each one when the last view of the document that holds it is dropped,
and clears the buffers it decoded secrets from. Copies outside Nervix's control remain: the
operating system's page cache of a secret file, the environment block of an `env` secret, and the
command line or environment of an inline document.
