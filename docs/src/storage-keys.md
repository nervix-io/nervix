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
| `{ "file": "<path>" }` | A file holding the base64 text, optionally followed by one line ending. A [file reload](#reading-changes) reads the file again. |
| `{ "env": "<name>" }` | An environment variable holding the base64 text, read from the node's environment, which is fixed when the process starts. |
| `{ "base64": "<text>" }` | The secret written inline. Anyone who can read the document reads the secret. |

`openssl rand -base64 32` writes a valid secret file. Names (the scope, keys, entries, roots and
generations) are 1 to 255 bytes of UTF-8 without control characters, compared exactly. A name
appears once in its section, and every member not listed here is refused.

## Giving A Node Its Keys

| Option | Environment | Meaning |
| --- | --- | --- |
| `--storage-keys-file <path>` | `NERVIX_STORAGE_KEYS_FILE` | The document file. A [file reload](#reading-changes) reads it again, and the secret files it names. |
| `--storage-keys <json>` | `NERVIX_STORAGE_KEYS` | The document itself, fixed until the node restarts. A file reload reads the secret files it names again. |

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

A node reads its key source as it starts, and again only when SIGHUP asks it to [reload its
files](node-file-reload.md): the document file, or the inline document, and every
secret file the document names, whatever their timestamps say. A changed file, elapsed time or an
earlier refusal starts no reload. Install every file first, then signal the node.

A reload changes the keys only when the document and every secret it names are present and valid,
and every other file the reload reads passed its check too; otherwise the node keeps every key it
has. A source that holds the keys in use, secret for secret, changes nothing.

## Replacing The Document

As the node starts, it adopts a valid document whole, adopts a generation whose secret it cannot
read as unavailable, and runs without keys when the document itself cannot be read or decoded,
reporting why. A reload is stricter, since the node already serves with the keys it holds:

| The reload finds | The node |
| --- | --- |
| A valid document whose secrets are all present and valid | Adopts it. A key or generation it leaves out is gone at once: an operation that needs it reports `not_configured`. |
| A document that is not valid JSON, is half written, breaks a rule of this chapter or exceeds a bound | Refuses the reload and keeps the adopted keys, reporting `invalid_material`. |
| A valid document that changes the scope, the metadata secret or the secret of a generation the node holds | Refuses the reload and keeps the adopted keys, reporting `invalid_material`. |
| A secret file holding something that is not a 32-byte base64 secret | Refuses the reload and keeps the adopted keys, reporting `invalid_material`. |
| A secret missing or unreadable | Refuses the reload and keeps the adopted keys, reporting `source_unreachable`, or `access_denied` when reading was refused. |
| The document missing or unreadable | Refuses the reload and keeps the adopted keys, reporting `source_unreachable` or `access_denied`. |

A refused reload is reported as often as it is asked for, and the next SIGHUP reads every file
again. Deleting a secret file or the document therefore revokes nothing: to remove a key or a
generation, leave it out of a valid document and reload. A node that started without a usable
document runs without keys until a reload finds the whole source valid. Nothing is remembered across
restarts, so a changed generation is only detected while a node runs; across a restart, a wrong
secret fails the integrity check of every data key wrapped under the right one.

## Rotation

Rotation is staged so that every node can read what any node writes:

1. Add the new generation to every node's document, keeping the active one, and send every node
   SIGHUP. Wait until every node reports the adoption.
2. Make the new generation active on every node and send every node SIGHUP. New writes use it; data
   written under earlier generations stays readable.
3. Remove an earlier generation, and reload, only when no data written under it remains.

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
clear: a local key the operator keeps, a HashiCorp Vault Transit key, a key in AWS KMS, a Google
Cloud KMS CryptoKey or a key held by Azure Key Vault. `nervix-cli storage-keys metadata` prepares
such a wrapped document offline, before any cluster exists. It needs no node, cluster session,
activation or license. It reads nothing but its configuration, the wrapping key's source and its
input, and a key service's own network: with a Vault key it reaches only the configured Vault, with
a token allowed to use the key ([HashiCorp Vault Transit](#hashicorp-vault-transit)), with an AWS
KMS key only AWS KMS and the sources of the provider's credentials ([AWS KMS](#aws-kms)), with a
Cloud KMS key only Cloud KMS and, for the workload's own token, its metadata server ([Google Cloud
KMS Keys](#google-cloud-kms-keys)), and with Azure Key Vault it needs network access to the vault
and a Microsoft Entra identity allowed to use the configured key.

| Command | What it does |
| --- | --- |
| `generate` | Draws a fresh 32-byte secret and writes it wrapped: from AWS-LC's secure random generator, or from AWS KMS's `GenerateDataKey` for an AWS KMS key. |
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
was, whichever kinds of key it moves between. A different secret or scope is a change of the
metadata secret, which makes earlier lookups and headers unreadable ([Rotation](#rotation)), never a
rewrap.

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
    "aws": {
      "kind": "aws_kms",
      "region": "eu-central-1",
      "account": "123456789012",
      "keys": {
        "metadata": { "key_id": "alias/nervix-metadata" }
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
| `kind` | `local` for keys held in local files or other key-document secret sources. `vault` for keys already provisioned in a HashiCorp Vault Transit engine, with the members [HashiCorp Vault Transit](#hashicorp-vault-transit) lists. `aws_kms` for keys in AWS KMS, with the members [AWS KMS](#aws-kms) lists. `google_cloud_kms` for Cloud KMS CryptoKeys of one project, with the members [Google Cloud KMS Keys](#google-cloud-kms-keys) lists. `azure_key_vault` for keys already provisioned in Azure Key Vault ([Azure Key Vault](#azure-key-vault)). |
| `keys` | The provider's wrapping keys by name, at least one: a local key with its `secret` in one of the key document's three forms, an AWS KMS key with its `key_id`, an Azure Key Vault key with its name in the vault. A Vault provider declares no keys: a command names the Transit key directly. A Google Cloud KMS provider declares none: `--key` names the CryptoKey. |

A local wrapping key is 32 random bytes written as standard base64, like every secret of the key
document; `openssl rand -base64 32` writes one. The configuration follows the key document's rules
for names, duplicates and unknown members, and its `storage-keys-max-document-bytes` and
`storage-keys-max-entries` bounds at their defaults, counting each key as an entry. A member a kind
does not declare is refused, and an invalid member is refused by its name, as in `the aws_kms
provider "aws" has an invalid endpoint`. Keep a wrapping key apart from the documents it wraps:
whoever reads both reads the secret.

### AWS KMS

An `aws_kms` provider declares customer-managed symmetric encryption keys of one AWS account and
region. Its declaration holds no credential.

| Member | Meaning |
| --- | --- |
| `region` | Required. The region code, such as `eu-central-1`: requests are signed for it and reach its standard AWS KMS endpoint unless `endpoint` names another. 1 to 63 lowercase letters, digits and hyphens, beginning with a letter and ending with a letter or digit. |
| `account` | Required. The 12-digit ID of the AWS account every key of the provider belongs to. A key of another account is refused before it wraps or opens anything. |
| `profile` | Optional. The profile of the shared AWS config and credentials files whose credentials the provider uses, named like a provider. Without it, the AWS SDK's own choice applies: `AWS_PROFILE`, or `default`. |
| `endpoint` | Optional. An `https` URL of a host and an optional port, without credentials, path, query or fragment, that every AWS KMS request reaches in place of the region's standard endpoint: a FIPS endpoint such as `https://kms-fips.us-east-1.amazonaws.com`, a VPC endpoint or a test service. |
| `trust` | Optional. `{"ca_file": "<path>"}`: the provider's connections trust the PEM certificates of that file alone, read up to 1 MiB, in place of the platform's root certificates. |
| `timeout_ms` | Optional. A positive bound, in milliseconds, on each request, its host lookup and connection included. Without it, a request waits for its answer until Ctrl-C cancels the command. The AWS SDK's connect timeout applies either way. |
| `keys` | Each key by name with its `key_id`: a key ARN, an alias name such as `alias/nervix-metadata`, an alias ARN or a key ID, 1 to 2048 visible ASCII characters. |

The credentials come from the AWS SDK's default chain, as the AWS CLI finds them: the
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN` environment variables; the
shared config and credentials files with the provider's profile, single sign-on, role and
`credential_process` profiles included; a web identity token named by `AWS_ROLE_ARN` and
`AWS_WEB_IDENTITY_TOKEN_FILE`; the ECS and EKS container credential endpoints; and EC2 instance
metadata. Choose the identity before running a command: whatever the chain finds first signs the
requests, and the account check refuses only a key of another account. The AWS KMS endpoint never
comes from the environment or a profile, only from `endpoint` or the region; the services the chain
itself asks, such as AWS STS for a web identity, keep their usual endpoints and settings.

Every connection of the provider, to AWS KMS and to the services its credentials chain asks,
resolves its host through the CLI's resolver (the `--dns-*` options) and takes no proxy; a TLS
connection runs on AWS-LC and trusts the platform's roots or the provider's CA file. Each request is
made once: a command that failed is run again. A request AWS KMS refused is reported by its
operation and AWS KMS's error code, such as
`AWS KMS DescribeKey was refused: AccessDeniedException`, never by the service's message. A request
no answer reached is reported by why: its endpoint's host did not resolve, its connection failed,
it ran out of time, or the AWS SDK found no credentials to sign it with.

Before a key wraps, the command asks AWS KMS to describe it and records the ARN of the key it
names at that moment, after checking that the key is enabled, symmetric (`SYMMETRIC_DEFAULT`), for
encryption and decryption, managed by the customer and of the provider's account. Every request
then names that ARN, and every answer must name it too. `generate` asks `GenerateDataKey` for a
32-byte key (`AES_256`), and `wrap` and the target of `rewrap` ask `Encrypt`. Opening a document,
the source of `rewrap`, describes the ARN the document records, checks it the same way and asks
`Decrypt` with that ARN. A document therefore opens through the key that wrapped it after an alias
moves or the key name is declared for another key, and through every rotation AWS KMS makes under
that ARN, while a key that did not wrap it is refused.

Every request carries one encryption-context pair, `nervix-metadata`, whose value is the standard
base64 of SHA-256 over the association the binding covers: the scope and the whole authority record,
key ARN included ([The Derivation Input](#the-derivation-input)). AWS KMS binds the ciphertext to it,
so a document whose scope or authority was changed does not open. AWS CloudTrail records the pair,
which shows no scope, provider or key name. The key's policy or the caller's IAM policy grants
`kms:DescribeKey` and, for each command that uses the key, `kms:GenerateDataKey` (`generate`),
`kms:Encrypt` (`wrap`, and the key `rewrap` writes under) or `kms:Decrypt` (the key `rewrap` opens
through). A policy can require the pair with the `kms:EncryptionContextKeys` condition key.

### HashiCorp Vault Transit

A Vault provider names one Vault server and the Transit engine mount that holds its keys. The key a
command names with `--key` is the Transit key's own name: here `ledger-a7`.

```json
{
  "scope": "acme-prod",
  "providers": {
    "internal-vault": {
      "kind": "vault",
      "address": "https://vault.internal:8200",
      "namespace": "finance",
      "mount": "transit",
      "token_file": "/run/vault-agent/token",
      "ca_file": "/etc/nervix/vault-ca.pem"
    }
  }
}
```

| Member | Meaning |
| --- | --- |
| `address` | Required. The trusted HTTPS address of the Vault server: an `https` URL with a host and an optional port, and no user information, path, query or fragment. Every request goes there, never to an address a document names. |
| `namespace` | Optional. The Vault Enterprise namespace of the mount, sent with every request in the `X-Vault-Namespace` header. It is visible ASCII. |
| `mount` | Required. The path the Transit engine is enabled at, such as `transit` or `team/transit`: segments joined by `/`, none of them empty, `.` or `..`. |
| `token_file` | Required. The file that holds the Vault token, such as the file sink of a Vault Agent. Nervix reads it again for every request, so a token the agent renews or replaces is used from the next request on, and it never writes or prints the token. |
| `ca_file` | Required. The PEM file of the certificate authorities that may sign the server's certificate. Only its certificates are trusted. |

```bash
nervix-cli storage-keys metadata generate --config providers.json --provider internal-vault --key ledger-a7 --output metadata.json
nervix-cli storage-keys metadata wrap --config providers.json --provider internal-vault --key ledger-a7 --input-file metadata.secret --output protected.json
nervix-cli storage-keys metadata rewrap --config providers.json --input previous.json --provider internal-vault --key ledger-a7 --output next.json
```

`generate` asks Transit's `datakey/plaintext` operation for a fresh 256-bit key, `wrap` and the
destination of `rewrap` use `encrypt`, and the source of `rewrap` uses `decrypt`, all under the
named key. The key must already exist, of the `aes256-gcm96` type. Nervix never enables an engine
or creates, rotates or configures a key. The token needs `update` on exactly the operations it
uses, and nothing else:

```hcl
path "transit/datakey/plaintext/ledger-a7" { capabilities = ["update"] }
path "transit/encrypt/ledger-a7"           { capabilities = ["update"] }
path "transit/decrypt/ledger-a7"           { capabilities = ["update"] }
```

Never grant `create` on an `encrypt` path: with it, Transit creates a key that does not exist on
its first use. With `update` alone, or with `disable_upsert` set on the mount's key configuration, a
missing key is refused and stays missing. Remote provisioning follows the CLI's
`--dns-resolver-config`, `--dns-hosts-file` and `--dns-name-server` options.

The document keeps the whole ciphertext Transit returns, `vault:v<version>:…`, as its wrapped secret,
and Nervix never reads the version from it: Vault decrypts with the version the ciphertext names.
After a key rotates, earlier documents still open while the key's minimum decryption version allows
their version, and rewrapping a document under the same key moves it to the newest version. Raising
the minimum decryption version past a document's version makes it unopenable until the minimum is
lowered again. [Transit key rotation](https://developer.hashicorp.com/vault/docs/secrets/transit#working-set-management)

A request has no deadline of its own: the command waits until Vault answers or the connection fails,
and Ctrl-C cancels it. It is sent once, follows no redirect and reads no proxy from the environment.
An answer is read up to 64 KiB, the token file up to 16 KiB and the CA file up to 1 MiB.

### Google Cloud KMS Keys

A `google_cloud_kms` provider wraps the metadata secret under a symmetric
`GOOGLE_SYMMETRIC_ENCRYPTION` CryptoKey that already exists: Nervix creates, rotates and manages no
key. `--key` names the CryptoKey by its full resource name,
`projects/PROJECT/locations/LOCATION/keyRings/KEY_RING/cryptoKeys/KEY`, and the key must belong to the
provider's `project`. A short name, an alias, a version's name or a key of another project is refused
before any request is sent, so the document always names the whole resource and one provider never
reaches another project's keys.

| Member | Meaning |
| --- | --- |
| `endpoint` | Required. The Cloud KMS gRPC endpoint, an `https` origin with no path, such as `https://cloudkms.googleapis.com` or a regional endpoint. |
| `project` | Required. The Google Cloud project ID every key the provider names must belong to. |
| `credentials` | Required. `{"metadata": {}}` for the workload's own service account from the metadata server, with an optional `endpoint` origin, or `{"access_token": {"file": "<path>"}}` or `{"access_token": {"env": "<variable>"}}` for a short-lived access token. |
| `ca_file` | Optional. A PEM file of certificate authorities the endpoint's certificate may chain to, beside the bundled public roots. |
| `timeout_ms`, `attempts`, `retry_delay_ms` | Required. How long one request may take, dialling and its token request included; how many times one operation is tried while its failures are transient, at least 1; and how long to wait before each further attempt. |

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

A document an AWS KMS key wrapped also records the key's ARN:

```json
{
  "scope": "acme-prod",
  "authority": {
    "kind": "aws_kms",
    "provider": "aws",
    "key": "metadata",
    "key_arn": "arn:aws:kms:eu-central-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab",
    "algorithm": "symmetric-default"
  },
  "wrapped": "<base64>",
  "binding": "<base64>"
}
```

| Member | Meaning |
| --- | --- |
| `scope` | The deployment's scope. |
| `authority` | The provider kind, logical provider and key names, and algorithm. A local key uses AES-256 key wrapping, NIST SP 800-38F KW (`aes-256-kw`), whose integrity check refuses what another key wrapped. A Vault authority names the Transit key type (`aes256-gcm96`) and also records the key's `mount` and, when the provider has one, its `namespace`. An AWS KMS authority also records the `key_arn` of the key that wrapped the secret, 1 to 256 characters of letters, digits and `:/-_.`, and wraps with AWS KMS's symmetric encryption (`symmetric-default`). A Cloud KMS authority names the CryptoKey's full resource name as `key` and the algorithm `google-symmetric-encryption`. An Azure authority also records its `tenant` and the exact versioned key identifier (`kid`) returned by the vault. |
| `wrapped` | The wrapped secret as standard base64: 1 to 8192 opaque bytes. Local wrapping produces 40 bytes. Vault wrapping keeps the whole `vault:v<version>:…` ciphertext text Transit returns. AWS KMS wrapping keeps the exact ciphertext AWS KMS returned, a Cloud KMS key the exact ciphertext Encrypt answered with, and Azure wrapping the RSA ciphertext bytes returned by the vault. |
| `version` | For a Cloud KMS key only, which always has one: the full name of the CryptoKeyVersion Encrypt reported it used, a version of the document's key. Refused for every other kind; an Azure authority names its version in its `kid`, and a Vault ciphertext carries its own. |
| `binding` | 32 bytes derived from the secret over the scope, the authority and any `version`, with a purpose of their own ([The Derivation Input](#the-derivation-input)). |

Opening a document unwraps its secret through the key it names and derives the binding again. A
document whose scope, authority or version was edited, or whose wrapped secret was exchanged, is
refused, and so is a key that did not wrap it, even under the name of one that did. The document holds nothing
secret: the wrapped secret opens only through its key, and the binding reveals no more of the secret
than a generation identity does. A document is at most 16 KiB, and every member it does not list is
refused.

For a Vault document, the provider resolves through the operator's configuration, and its namespace
and mount must be the ones the document records before Nervix sends a request. The server's address
is not part of the document: a document opens through whichever configured address serves the same
key, such as a disaster-recovery copy of the Vault, and a Vault that does not hold the key refuses
to decrypt it. The binding covers the namespace and the mount, along with the other authority
members, whatever Transit authenticates itself.

For an AWS KMS document, the provider and key names resolve through the operator's configuration,
which supplies the region, account, endpoint, trust and credentials. Only the key ARN comes from the
document: the CLI describes it through the provider's endpoint and refuses it unless it is a usable
key of the provider's account before `Decrypt` names it.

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
| The configuration | It cannot be read, is not valid, exceeds a bound, declares an unsupported kind or a member its kind does not declare, or holds an invalid member. |
| The key | Its provider or name is not declared, or its secret is `source_unreachable`, `access_denied` or `invalid_material`, as a key document's would be. |
| A Vault key | `source_unreachable`: the server cannot be reached or its certificate is not trusted. `access_denied`: Vault refuses the token or the operation, as it refuses `encrypt` under a missing key to a token without `create`. `not_configured`: Vault reports no such key or mount. `invalid_material`: the token file or Vault's answer is not of its form. Vault's own words end the report. |
| An AWS KMS key | `not_configured`: AWS KMS does not find it in the region or refuses its key ID as an invalid ARN. `access_denied`: no credentials were found, AWS KMS refused the request, its signature or its credentials, or the key is disabled, pending deletion or otherwise not enabled. `source_unreachable`: the endpoint's host did not resolve, the connection failed or broke, the request ran out of its bound, or AWS KMS was throttling, failing, unavailable or answered with an error code the CLI does not know. `invalid_material`: the CA file holds no certificate a TLS client can trust or exceeds 1 MiB, the key is of another account, not symmetric, not for encryption or managed by AWS, AWS KMS refused the request as invalid, or an answer was incomplete or named another key. A CA file that cannot be read is `source_unreachable` or `access_denied`, as a secret file would be. |
| A Google Cloud KMS key | Not a CryptoKey's full resource name, or of another project than its provider's, before any request. Otherwise as Cloud KMS refuses it, as [Google Cloud KMS Keys](#google-cloud-kms-keys) lists. |
| The secret file of `wrap` | It cannot be read, or does not hold the base64 of exactly 32 bytes. |
| The document of `rewrap` | It is not a valid document, is of another scope than the configuration, names a provider of another kind or a key the configuration does not declare or that did not wrap it, or fails its binding. |

The secret never appears in what a command prints, its errors or a temporary file: a refused secret
file is described only by the position where it went wrong, never by its characters. The CLI holds
the secret in memory only while the command runs and clears it when it drops it. With an AWS KMS
key, the secret also passes through the AWS SDK's request and answer buffers, which the CLI clears
where it takes them back and cannot clear inside the SDK.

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

`L` is the derived width in bits as four big-endian bytes, `len8` one length byte and `len16` two
big-endian length bytes. The purpose byte selects the context's layout:

| Purpose | Byte | Context |
| --- | --- | --- |
| Wrapping key of a root | 1 | `len8(root) root len8(generation) generation selector` |
| Lookup-token key | 2 | empty |
| Private-header key | 3 | the 16-byte object identity |
| Generation identity | 4 | `kind len8(key) key len8(generation) generation`, kind 1 single, 2 dictionary, 3 root |
| Binding of a wrapped metadata document | 5 | `kind len8(provider) provider len8(key) key algorithm`, followed by the authority-specific fields. Local kind 1 uses algorithm 1 (`aes-256-kw`) and adds no fields. Vault kind 2 uses algorithm 1 (`aes256-gcm96`) and adds the namespace, `0` or `1 len8(namespace) namespace`, then `len8(mount) mount`. AWS KMS kind 3 uses algorithm 1 (`symmetric-default`) and adds `len16(key_arn) key_arn`. Google Cloud KMS kind 4 uses algorithm 1 (`google-symmetric-encryption`) and adds no fields. Azure kind 5 uses algorithm 1 (`RSA-OAEP-256`) and adds the 16-byte tenant UUID followed by the exact versioned key identifier in the remaining bytes. A kind that reports a key version, Google Cloud KMS, then adds `len16(version) version` |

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
| A wrapped metadata document | At most 16 KiB, read up to one byte more; its wrapped secret 1 to 8192 bytes, its key ARN 1 to 256 bytes and its key version at most 294 bytes. |
| A Vault provider's files and answers | A token file is read up to 16 KiB, a CA file up to 1 MiB and a Transit answer up to 64 KiB. |
| An AWS KMS declaration | A region code of 1 to 63 bytes, a key ID of 1 to 2048 bytes and a CA file of at most 1 MiB. |

The two settings are node capabilities ([Node Settings](node-settings.md#the-servers-settings));
the offline commands read a providers configuration within their defaults. The secret, name,
selector and wrapped document bounds are fixed by the formats above, identical on every node and
every command. A wrapped secret's bound sits above the longest ciphertext any planned key service
documents for a 32-byte secret.

## What A Node Reports

The `starting nervix server` line names the source: `file <path>`, `inline (redacted)` or `none`.
Each adoption is logged at `info` with how many single keys, dictionary entries, roots and
generations the document defines and how many generations are unavailable, and each unavailable
generation is logged as a warning with its class. A source the node cannot read or adopt as it
starts is logged as a warning, once. A refused reload is reported by the reload's own outcome,
`node file reload refused; the node keeps every file it had`, once for each attempt ([What Each
Attempt Reports](node-file-reload.md#what-each-attempt-reports)). Either cause names the document
or the key whose secret failed, with its class, and, for a malformed document, the line and column,
never the document's text or a secret file's path.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `nervix_storage_keys_state` | `state`: `no_source`, `adopted`, `kept`, `unavailable` | 1 for what the source provides now; `kept` is an adopted document after a refused replacement. |
| `nervix_storage_keys_entries` | `kind`: `single`, `dictionary`, `root` | Keys of each kind the adopted document defines. |
| `nervix_storage_keys_generations` | `availability`: `available`, `unavailable` | Generations of the adopted document by whether their secret is available. |
| `nervix_storage_keys_reload_failures_total` | `class`: `invalid_material`, `source_unreachable`, `access_denied` | Reads that adopted nothing because the key source failed: the first read as the node starts, and each reload the key source refused. |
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
