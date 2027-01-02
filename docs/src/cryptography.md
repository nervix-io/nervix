# Cryptography

This chapter owns the cryptography Nervix runs: the boundary its own code takes cryptography from
and the providers it builds by purpose; the algorithm policy, with the interconnect's fixed set
and the outward TLS policy; digests, randomness, password credentials, signing and symmetric
encryption; the register of non-security hashes; the inventory of cryptography outside AWS-LC in
the product graph; the check and the `non_aws_lc_crypto` count that hold these rules; the steps the
FIPS 140-3 migration takes and the services it covers; the FIPS module manifest, the FIPS images and
what a release and a deployment may claim about the validated module; and the guarantees, limits and
evidence of all of it. The
Cryptography section of `AGENTS.md` states the rules every change follows, and this chapter
defines them.

Nervix is preparing for FIPS 140-3. The preparation moved every cryptographic decision Nervix owns
onto one AWS-LC boundary while the stored shapes those decisions reach were still cheap to change,
so that the migration only has to replace the module underneath. The FIPS build, the `fips` feature
of `nervix-server` and `nervix-cli`, now links AWS-LC's FIPS module in place of the ordinary one,
and the images it produces are candidates: no image claims the validated module until release
qualification admits it ([FIPS Module Claims](#fips-module-claims)). The rules bind every change
from the moment they land, including work in flight on other branches: `just ratchet`, which
`just validate` and CI's checks run, refuses authored cryptography outside AWS-LC, a second AWS-LC
module in the ordinary or the FIPS build and a count of product dependencies above its baseline
([The Check And The Count](#the-check-and-the-count)).

## The Boundary

`nervix-crypto`, in `crates/crypto`, is the single source of Nervix-authored cryptography. It is an
engine-layer crate built only on AWS-LC: `aws-lc-rs`, rustls's AWS-LC provider and, for
stack-resident incremental SHA-256, the same module's native bindings. Beside them it uses the
primitive boundary for shared ownership and initialization and the shared error-reporting
contracts. It knows no Nervix Model, graph, connector, credential format or runtime policy. It
owns:

- the rustls `CryptoProvider` of each purpose, built in one place: the interconnect's fixed set of
  approved algorithms and the provider of outward-facing TLS;
- digests used for security, SHA-256 and SHA-512, and their constant-time comparison;
- secure random values;
- password derivation, PBKDF2-HMAC-SHA-512;
- key derivation, NIST SP 800-108 counter mode with HMAC-SHA-256;
- authenticated encryption, AES-256-GCM, with nonces that never repeat under one key or that the
  module generates for each invocation, and the invocation and length limits of NIST SP 800-38D;
- key wrapping, AES-256 KW of NIST SP 800-38F (RFC 3394), for 256-bit data keys;
- keyed lookup tags, full-width HMAC-SHA-256;
- fixed-width secrets, held in one heap cell, compared in constant time and cleared when dropped;
- signing: ECDSA P-256/SHA-256 with its key ownership, ML-DSA-65 JWS, RS256 JWT signing with
  unencrypted PKCS#8 PEM RSA keys (>= 2048 bits) and DER SubjectPublicKeyInfo SHA-256
  fingerprints, and the Ed25519 signature NATS authentication needs;
- the linked module's runtime status.

Two crates beside it complete the boundary without implementing cryptography.
`nervix-crypto-policy`, in `crates/crypto/policy`, is a primitive-layer crate owning the TLS
algorithm identities: exact names, IANA identifiers, alias membership and bounded ordered
selections. Models, settings and the browser console share those typed identities without a
native TLS or runtime dependency. `nervix-tls`, in `crates/tls`, is the engine that publishes a
node's committed outward algorithm pair and caches the connection configurations new connections
capture; it takes every provider from `nervix-crypto`. It also reads the PEM text of TLS files with
the maintained parser and says what is wrong with one by the [kind of its
damage](./errors-and-diagnostics.md#tls-files), never by what it holds.

No other Nervix crate implements cryptography or builds or installs a provider. [The
check](#the-check-and-the-count) refuses an authored use of another implementation anywhere in
product code, the boundary included, and refuses operating-system entropy or a provider
installation outside `crates/crypto`.

`provider::module_mode` reports the linked module's runtime FIPS status as `ModuleMode`, through
AWS-LC's runtime FIPS check and independently of TLS algorithm selection. The ordinary Nervix build
reports `ModuleMode::Ordinary`. An approved algorithm or selected TLS suite does not establish a
validated backend or deployment. A service's FIPS qualification must select one consistent FIPS
module throughout its dependency graph and run the boundary's vectors there. The boundary's `fips`
feature makes that selection beneath it: `aws-lc-rs` on `aws-lc-fips-sys`, the rustls FIPS
provider, and the native SHA-256 context on the same module, so the build links that module alone
and `module_mode` reports `ModuleMode::Fips`, which the boundary's own test asserts for each
configuration. The licensing service's FIPS configuration enables the feature, and so does Nervix's
FIPS build: `nervix-server`'s `fips` feature enables it beside librdkafka's FIPS backend ([The FIPS
Migration](#the-fips-migration)), and `nervix-cli`'s enables it for the CLI.

In a FIPS build, `provider::verify_fips_module` proves the linked module is the one the build
claims before anything relies on it: AWS-LC's runtime FIPS check reports approved mode, the
module's integrity test and its self-tests pass, and `awslc_version_string` reports
`provider::FIPS_MODULE_VERSION`, the version string `tests/fips-module.toml` pins, which
`just validate-fips-module` holds equal to the manifest. A FIPS server runs it first in its
[startup preflight](node-settings.md#the-startup-preflight) and refuses to start when a check
fails. `provider::read_module` gives the module's report: its mode, its version string and whether
it runs in approved mode. The `crypto-module` command of `nervix-server` and `nervix-cli` prints
that report as one JSON object, such as
`{"mode":"fips","version":"AWS-LC FIPS 4.2.0","approved_mode":true}`. In a FIPS build the command
verifies the module first and fails when a check refuses it. An ordinary build reports its module,
`ordinary`, as not approved. The server answers the command before it reads any node option, so
it runs in an image with no configuration.

## Providers By Purpose

| Purpose | Where Nervix obtains it |
| --- | --- |
| TLS provider | `nervix-crypto` installs the outward provider through rustls's process-default installation and supplies an independent checked interconnect provider. Shared connector TLS, native sessions, the web console's HTTPS listener and TLS VHOSTs use the committed outward policy; SQS projects the boundary's typed outward choice into Smithy's mode, preserving the SDK's cipher filtering. |
| Security digests | `nervix_crypto::digest` obtains SHA-256 and SHA-512 from AWS-LC. The interconnect trust-root fingerprint, the expression function `sha256()` and the licensing protocol's canonical request, condition and impact digests use this boundary, as do the non-security identities that chose SHA-256: the inferencer model identity, state inspection's page fingerprints and exchanged body digests, and the cluster licensing inspection's fingerprint. |
| Digest comparison | `nervix_crypto::digest::equal` compares equal-width digest arrays through AWS-LC's constant-time comparison. |
| ECDSA signatures and keys | `nervix_crypto::ecdsa` owns P-256/SHA-256 fixed `r‖s` signing and verification, PKCS#8 v1 key generation/import/export, and uncompressed public-point coordinates. |
| ML-DSA-65 keys and JWS documents | `nervix_crypto::ml_dsa` owns AWS-LC key generation and import for cluster identity. `nervix_crypto::jws` owns the maintained JWS library's AWS-LC provider, RFC 9964 signatures and SHA-256 public-key thumbprints. The [licensing protocol](./licensing-protocol.md) owns the documents it signs. |
| RSA PKCS#8 keys and RS256 JWTs | `nervix_crypto::rsa` owns unencrypted PKCS#8 PEM RSA key loading (>= 2048 bits, bounded to 16 KiB), DER SubjectPublicKeyInfo SHA-256 fingerprinting, and RS256 JWT signing and verification through the maintained `jsonwebtoken` AWS-LC provider. The Snowflake connector owns Snowflake claim policy (`iss`, `sub`, `iat`, `exp`). |
| Backend status | `nervix_crypto::provider` reports the linked AWS-LC module's runtime FIPS status as `ModuleMode` and its version string, independently of TLS algorithm selection, and in a FIPS build verifies its approved mode, integrity test, self-tests and version. |
| Secure randomness | `nervix_crypto::random` obtains bytes and unsigned 64-bit values from AWS-LC's operating-system-seeded generator, for interconnect entropy, password salts and the cluster identity's UID. |
| Password derivation | `nervix_crypto::password` uses AWS-LC PBKDF2-HMAC-SHA-512 and its constant-time verifier, only with the iteration count, salt and password lengths the FIPS module approves. |
| Key derivation | `nervix_crypto::kdf` uses AWS-LC's SP 800-108 counter-mode KBKDF with HMAC-SHA-256; the [storage key provider](storage-keys.md#the-derivation-input) and the [state inspection continuation codec](state-inspection.md#sealing) own the fixed inputs they derive from. |
| Authenticated encryption | `nervix_crypto::aead` uses AWS-LC's AES-256-GCM: a `Sealer` owns one key and numbers its 96-bit nonces deterministically, and a `RandomNonceSealer` owns one key and takes each 96-bit nonce from the module's internal generation; both refuse a plaintext above the SP 800-38D length and the invocation after 2^32. Sealed state inspection continuations use the `RandomNonceSealer`. |
| Key wrapping | `nervix_crypto::key_wrap` uses AWS-LC's SP 800-38F AES-256 KW to wrap a 256-bit data key into 40 bytes and refuses a wrapped key that fails its integrity check. |
| Keyed lookup tags | `nervix_crypto::mac` uses AWS-LC's HMAC-SHA-256 and returns the full 32-byte tag, verified in constant time. |
| Secrets | `nervix_crypto::secret::SecretBytes` holds a fixed-width secret in one heap cell, compares it in constant time and clears it on drop; `Debug` names only its width. |
| NATS user authentication | `nervix-crypto` prepares the Ed25519 signing key and signs the nonce with AWS-LC. The NATS connector owns seed and credentials decoding, public-key encoding and the driver callback. |
| Other digests | BLAKE3, xxHash and MD5, for the non-security content checks, identities, fingerprints, sampling, sketches and expression functions in the [classification register](#classification-register). |

## Algorithm Policy

Anything that protects confidentiality, integrity or authenticity uses an algorithm AWS-LC provides
and FIPS 140-3 approves, such as the SHA-2 family, HMAC, AES-GCM, PBKDF2, RSA and ECDSA signatures,
and ECDH over P-256 and P-384.

A non-approved hash serves only a non-security purpose. BLAKE3, MD5, SHA-1, xxHash and CRC are
non-approved. A purpose is non-security when its threat model has no adversary who can write the
hashed data: detecting corruption, identifying content, partitioning or detecting a change. A
purpose is a security purpose when the digest protects against tampering or establishes
authenticity, for example an integrity claim about an archive someone could modify, or a digest
compared with input an attacker supplies to authorise something. A security purpose takes SHA-256
from the boundary instead. The site records its non-security purpose, and the [classification
register](#classification-register) lists it.

No change adds a dependency that brings a cryptography implementation other than AWS-LC into the
`nervix-server` product graph. A connector need that cannot be met is recorded on that connector's
epic, and the [inventory](#inventory-outside-aws-lc) lists what the product links today.

The product links one AWS-LC, so that FIPS brings one module. `aws-lc-rs` and librdkafka share it:
Nervix's fork of `rust-rdkafka` builds librdkafka's TLS against the `aws-lc-sys` that `aws-lc-rs`
links, with that crate's `ssl` feature, so an upgrade of `aws-lc-rs` that moves to another
`aws-lc-sys` moves the fork in the same change. A second `aws-lc-*-sys` crate, or a second version
of one, is a defect, and [the gate](#the-check-and-the-count) refuses it.

### Interconnect TLS

The interconnect uses TLS 1.3 with `TLS_AES_256_GCM_SHA384` and `TLS_AES_128_GCM_SHA256`. The
ordinary build offers `secp256r1`, `secp384r1` and `X25519MLKEM768` in the pinned AWS-LC
provider's order. The FIPS build offers only `X25519MLKEM768` and uses ML-DSA-65 for the
certificate path and both peers' handshake signatures. In both builds a node checks its own
credentials before it installs them, at startup and before every replacement. The chain must
reach one of the bundle's own anchors with the build's permitted signature algorithms, carry both
TLS purposes and be valid by the bundle's certificate clock. The identity checks and typed refusals
are listed under [Peer Identity And
Authentication](interconnect.md#peer-identity-and-authentication). Both sides verify peer
certificates with the bundle's certificate clock.

The exchange has TLS supported-group value `0x11EC` ([RFC 10024](https://www.rfc-editor.org/rfc/rfc10024.html)).
The pinned rustls provider classifies this hybrid through the ML-KEM component, which contributes
the first shared secret. ML-DSA-65 uses TLS signature scheme `0x0905`
([IETF TLS ML-DSA draft 06](https://datatracker.ietf.org/doc/html/draft-ietf-tls-mldsa-06/)) and
the X.509 algorithm identifier in [RFC 9881](https://www.rfc-editor.org/rfc/rfc9881.html). The
[release manifest](#fips-module-claims) governs any FIPS 140-3 validation claim for the module
and deployment.

The set is a fixed contract, not a setting. A node needs the interconnect to reach the cluster, and
by the [Node Settings](node-settings.md#reachability-determines-layering) layering rule nothing it
needs to reach the cluster depends on a value it learns only after reaching it, which is how a node
learns a cluster parameter. A node-local value would let two peers disagree on the one channel they
share. The fixed policy is selected by the build. Its suites and groups each declare
`nervix::constant(fixed, ...)` with that reason, and the
[outward policy](#outward-tls-policy) never reaches the interconnect, whatever it selects. [Cluster
Interconnect](interconnect.md#listener-and-peer-topology) owns the listener, its mutual
authentication and the certificate clock.

### Outward TLS Policy

Outward TLS is a committed cluster policy. `OUTWARD_TLS_CIPHER_SUITES` and
`OUTWARD_TLS_KEY_EXCHANGE_GROUPS` each default to `fips`. Bootstrap flags are
`--outward-tls-cipher-suites` / `NERVIX_OUTWARD_TLS_CIPHER_SUITES` and
`--outward-tls-key-exchange-groups` / `NERVIX_OUTWARD_TLS_KEY_EXCHANGE_GROUPS`; their values are comma-separated
names. After bootstrap, change them through Plexus:

```plexus
ALTER CLUSTER SET
  OUTWARD_TLS_CIPHER_SUITES = ('fips', 'TLS13_CHACHA20_POLY1305_SHA256'),
  OUTWARD_TLS_KEY_EXCHANGE_GROUPS = ('fips', 'X25519');
```

Each list contains exact IANA/rustls names or aliases, matched case-insensitively. An alias expands
at its position; repeated algorithms keep their first position. This order is preference order.
The record, `DESCRIBE CLUSTER` and resolved-settings logs contain typed resolved lists, never an
alias. An unknown or empty selection is refused with the setting and offending input. The complete
candidate must contain a TLS 1.3 suite; retaining any TLS 1.2 suite requires a TLS 1.2-capable group.
Changing both lists validates their final pair atomically, without judging an intermediate pair.

`nervix-crypto-policy`, beneath the native crypto implementation, owns the catalog and alias
membership once. `nervix-crypto` projects those identifiers to AWS-LC implementations in the same
order. The full catalog is:

| Selection | Exact rustls names, in catalog order |
| --- | --- |
| Cipher suites | `TLS13_AES_256_GCM_SHA384`, `TLS13_AES_128_GCM_SHA256`, `TLS13_CHACHA20_POLY1305_SHA256`, `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`, `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`, `TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256`, `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384`, `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`, `TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256` |
| Key exchange groups | `X25519MLKEM768`, `X25519`, `secp256r1`, `secp384r1`, `secp256r1MLKEM768`, `MLKEM768`, `MLKEM1024` |

Alias expansion starts with `X25519MLKEM768` to preserve the product's post-quantum preference.
Explicit names before an alias can select another preference. Preference ranks are declared with
the catalog and remain independent of serialized enum identities.

The TLS 1.3 suites also accept their IANA spellings `TLS_AES_256_GCM_SHA384`,
`TLS_AES_128_GCM_SHA256` and `TLS_CHACHA20_POLY1305_SHA256`. `default` expands to the complete
catalog, including AWS-LC's non-default post-quantum groups. `fips` expands to the same catalog with
ChaCha20 suites and standalone X25519 excluded. Its hybrid classification follows rustls
0.23.46's post-quantum-first construction, just as the fixed interconnect does. `secp256r1`,
`secp384r1` and `X25519` support TLS 1.2; the other groups support TLS 1.3.

Protocol versions remain TLS 1.2 and TLS 1.3 as the TLS stack supports them, without a third
parameter. Operators can exclude TLS 1.2 by selecting only TLS 1.3 suites. Signature schemes remain
with the signature/FIPS migration. Approved membership selects algorithms; it does not certify an
ordinary AWS-LC build or a deployment.

The native `nervix-tls` engine publishes one node-owned immutable cipher/group pair. Listeners and
shared-provider connectors resolve it once at new connection construction, including SDK-created
reconnections. Each configuration template caches at most one resolved snapshot; unchanged policy
reuses it. A cloned template gets an independent cache so changed ALPN, trust or identity cannot
borrow another template's configuration. Existing connections retain their negotiated parameters,
trust and driver lifecycle. A policy installation changes no certificate, pool, task, buffer,
retry, acknowledgement or connection lifetime. HTTPS `DYNAMIC` certificate publication retains its
own revision barrier and receives the same algorithm resolver. Running settings are published only
after the node installs the complete policy. Before live parameter initialization, observation
listeners use the explicit `fips` bootstrap policy; graph admission retains its normal initialization
gate.

The maintained rustls connection-resolution seam and Tonic prebuilt-configuration entrypoint
preserve the dependencies' handshake, protocol and connection machinery. The interconnect retains
its independent fixed provider and TLS 1.3 mutual authentication under every outward policy.
Client tools, client-core and native bindings use the boundary's explicit `fips` provider, independent
of a provider an embedding host installed; the AWS KMS client of `nervix-cli`'s offline
`storage-keys metadata` commands is the driver-owned gap listed below. The storage keys' Google
Cloud KMS client takes its algorithms from the outward policy its caller supplies, through Tonic's
explicit provider; the command line supplies the default policy, whose algorithms are the `fips`
provider's. Rustls's process default remains AWS-LC's default provider for SDKs that construct their
own configurations; its first-installation ownership stays unchanged.

The governed shared-provider paths are HTTP requests, ClickHouse, BigQuery (its sign-in, REST
metadata and Storage Write API gRPC), Iceberg catalog/object storage, Pulsar, Redis subscriptions
and command pools, WebSocket connections, Syslog, Prometheus, Sentry, OTEL HTTP, Elasticsearch and
Snowflake.
Driver-owned TLS configurations are known gaps: Kafka/librdkafka, MQTT, NATS, RabbitMQ,
Postgres/MySQL pools, MongoDB, SQS/Smithy, the storage keys' AWS KMS client in `nervix-cli`
(Smithy) and OTEL gRPC. Their existing AWS-LC/provider and driver filtering contracts remain in
place; the cluster policy does not claim to govern them. The AWS KMS client, like SQS, projects the
boundary's typed outward choice into Smithy's mode and keeps the SDK's cipher filtering, and it
trusts the platform's roots or the provider's CA file alone. A new outward TLS listener or client
takes the committed policy through `nervix-tls`, or, when its driver owns the configuration, joins
this list of gaps in the same change.

Nervix reviews its own licensing client's TLS as a service of the product. For customer connector
traffic, the deployment assessment covers the configured transport, credentials and peer. This
applies both to shared-provider and driver-owned connections. See
[Customer connector uses](#customer-connector-uses).

## Digests And Randomness

The one-shot digests use `aws_lc_rs::digest`. Incremental SHA-256 wraps the maintained native
`SHA256_CTX` from the same AWS-LC module, keeping its state on the stack; the EVP context used by
`aws_lc_rs::digest::Context` allocates algorithm state. The direct `aws-lc-sys` pin moves together
with `aws-lc-rs` and librdkafka, preserving the single-module rule. With the boundary's `fips`
feature the context comes from `aws-lc-fips-sys`, the module `aws-lc-rs` then runs on, so such a
build references the ordinary module nowhere.

Cluster licensing inspection fingerprints its complete public Row schemas and encoded frames,
with length framing and the committed revision, through `nervix_crypto::digest::Sha256`. The
captured origin retains that digest. This bounded observation contains public identity and policy
facts; private cluster keys never enter its Row sections.

`digest::equal` uses AWS-LC's maintained constant-time primitive on equal-width arrays. Its work
does not depend on which digest byte differs; the width is public.

The boundary's random fill returns only a complete value. AWS-LC's `RAND_bytes` contract aborts
if sufficient entropy cannot be obtained and otherwise returns success. An unexpected error
returned to Rust takes the immediate process exit path ([Fatal
Shutdown](./shutdown.md#fatal-shutdown)). A controlled exit uses status `1`, including before the
runtime starts. An abort in the provider keeps the operating system's termination signal. The
transport's deterministic simulation callback belongs to the simulation and production draws from
AWS-LC. [AWS-LC random generator contract](https://aws.github.io/aws-lc/rand.h.html)

## Password Credentials

Password credentials carry a 128-bit salt and a 64-byte digest as fixed byte arrays, with a typed
algorithm and validated iteration count. No text password-hash format is stored. See
[Cluster User Management](./cluster-user-management.md) for the account directory, session
cutoff, and redaction architecture, and [Cluster Users](./cluster-users.md) for the operator
walkthrough.

### The Password Profile

Every build, ordinary and FIPS, accepts only the passwords and costs that AWS-LC's FIPS module
approves for PBKDF2 and that NIST's guidance for password verifiers permits, so a credential never
depends on the build that created or checks it.

| Bound | Value | Source |
| --- | --- | --- |
| Shortest password | 15 characters, each Unicode code point counted once | [SP 800-63B-4](https://pages.nist.gov/800-63-4/sp800-63b.html) section 3.1.1.2 requires passwords used alone to have at least 15 characters. The module approves PBKDF2 passwords from 14 bytes, which every 15-character password reaches. |
| Longest password | 128 bytes of UTF-8 | The module's security policy (certificate #5596, section 9.4) documents PBKDF2 passwords of 112 to 1,024 bits. That is 128 ASCII characters, or 64 two-byte characters. |
| Salt | 128 bits from AWS-LC's generator | Section 2.7 of the security policy requires at least 128 bits from the module's DRBG. |
| Iterations | 1,000 through 1,000,000, 210,000 by default | Section 2.7 approves PBKDF2 from 1,000 iterations. The upper bound limits the work one credential can request. |
| Pseudorandom function | HMAC-SHA-512 | An approved PRF of [SP 800-132](https://csrc.nist.gov/pubs/sp/800/132/final). |

`UserPassword` holds one password inside the profile, clears its buffer when dropped, and its debug
form never shows the password. Likewise `CreateUser`, client `ExecutionHandle`, `ConnectOptions`,
and parse-error reports redact user password material from debug output and clear transient
password buffers on release.

The shared Plexus grammar marks user password positions so that `nervix-cli`, `nervix-plexus-format`,
the web console, and the server keep user passwords out of saved CLI and browser command history,
history search, hints, autocomplete, diagnostic frames, previews, ordinary request digests, and
telemetry — protecting the whole submission whenever a password boundary cannot be cleanly
recovered. A masked rendering (`<redacted>`) is not a valid literal and can never execute as a
password or retry; retrying an uncertain `CREATE USER` under its execution reference still verifies
the submitted password against the admitted credential. Any later credential command must register
its password position in that same grammar owner in the change that introduces it.

Use interactive credential entry over TLS for non-local clusters. Shell arguments (`--password`,
`--command`), Plexus source files on disk, prior `.nervix_client_history` files written by earlier
releases (which Nervix never rewrites), and browser login URLs (`?auth=...`) remain separate
exposure surfaces outside Nervix's own output.

It refuses an input longer than 128 bytes before counting its characters. The boundary's
`nervix_crypto::password` takes `Iterations`, `Salt` and `Password` values that can only be built
inside the module's own approval conditions: at least 1,000 iterations, a salt of at least 16 bytes
and a password of 14 to 128 bytes. In a FIPS build it also reads the module's service indicator
around every calculation and refuses a result the module did not approve. The profile keeps that
refusal unreachable.

Nervix refuses input outside the profile before it has any effect:

- `CREATE USER` names the bound the password misses, for example `a password needs at least 15
  characters`, before any password work, and no user exists afterwards. A retried CREATE USER
  command whose password is outside the profile conflicts with the command its reference admitted.
- `ALTER USER … SET PASSWORD` gives a typed profile refusal before deriving a credential. A missing
  account is also refused before derivation. A successful new request always draws a fresh salt,
  including when the password text repeats. A replay compares with the credential admitted under
  that request's reference. It never compares with the account's current password or installs the
  credential again.
- A node refuses to start when `--initial-user-password` is outside the profile.
- `ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS` and the `--user-password-pbkdf2-iterations` seed refuse a count below
  1,000.
- A stored, restored or archived credential whose cost is below 1,000 fails to decode. State that
  holds one fails to load.
- A sign-in that presents a password outside the profile is refused the way a wrong password is,
  with the same answer for every name, and costs no password work. A disabled account with an
  in-profile password is refused with the same equal-work verification, pacing, generic response,
  and log policy as an absent account.

Accounts created with a shorter password before the profile existed can no longer sign in and are
created again. A cluster where every account has such a password is recreated.

`USER_PASSWORD_PBKDF2_ITERATIONS` is a committed cluster parameter: it promises the cost used when a new
user is created, rather than describing one node's capacity or a prerequisite for joining.
Its definition supplies the single default, 210,000, and accepts 1,000 through 1,000,000
iterations.
`PasswordCost` validates the same bound during construction, JSON decoding and archive decoding,
before any password work reaches the password semaphore. `PasswordCredential` has one current
profile, PBKDF2-HMAC-SHA-512, with the complete salt, digest and cost. Its debug representation
excludes salt and digest. Passwords themselves are never persisted.

The consensus publication retains the largest admitted verification cost. Creation-policy changes,
new users and restored users raise it; lowering the creation policy does not lower verification
work. An authentication captures that count and its optional user from one immutable publication.
Known, unknown and invalid names perform two native calls: verification followed by padding.
Their combined iteration count is the published work count plus 1,000, the module's minimum, so
the padding calculation is one the module approves too. Padding protects users created at a
smaller cost. At startup each node draws separate secure random salts for dummy
verification and padding. They stay with that running node and are never persisted or included
in diagnostics. Command replay compares the exact credential admitted with its CREATE USER,
without replacing its salt or digest. Credential work runs behind its own password semaphore and
reserves the 64-byte allocation of the maintained verifier; native HMAC scratch lives on the
blocking thread's bounded stack. Cancellation is checked before work and between the two authentication operations.

The Credentials memory class has 19 MiB shared by password work and mounted NATS credentials
files. Each password operation charges its 64-byte verifier buffer; a file charges its complete
length until the temporary contents are cleared.

### Service Coverage For Sign-In

PBKDF2 serves three different roles, and published guidance covers each one separately:

- **Storage key derivation.** SP 800-132 derives a key that protects stored data. The security
  policy approves AWS-LC's PBKDF service for that use: "Derived keys shall only be used in
  storage applications" (section 2.7).
- **Module operator authentication.** FIPS 140-3 Implementation Guidance D.N, Additional Comment 2,
  approves PBKDF2 for hashing the passwords a module checks for its own operators, when the
  module's security policy names that use. AWS-LC authenticates no operator (section 4.1).
- **An application's password verifier.** Nervix checks its own users' passwords, the role SP
  800-63B-4 calls a verifier. Section 3.1.1.2 has passwords "salted and hashed using a suitable
  password hashing scheme" and recommends "an approved password hashing scheme published in the
  latest revision of [SP800-132]", which is PBKDF2. Section 2 requires that "Cryptography used by
  verifiers operated by or on behalf of federal agencies" be validated to FIPS 140. Additional
  Comment 2 reads SP 800-63B the same way: "SP 800-63B approves the use of PBKDF2 as a compliant
  mechanism for password hashing and safe storage".

Nervix sign-in rests on the third role. SP 800-63B-4 is its written basis, and every calculation
stays inside the conditions under which the module's PBKDF service is approved. The one remaining
gap is section 2.7's storage-only wording, which predates Additional Comment 2. The module manifest
records it as the `password-verifier` assumption, and every claim names that assumption until AWS
or atsec answers (see [Assumptions](#assumptions)). Passing tests and an approved service
indicator support the claim, but neither is coverage on its own.

NIST decided in 2023 to add a memory-hard function to SP 800-132 but has published no draft. Until
it does, PBKDF2 is the only approved password hashing scheme, and the only password function
AWS-LC's FIPS module offers. See [FIPS Release Security Services](#fips-release-security-services).

## NATS Signing And The Preparation Boundary

NATS nkey and credentials-file authentication signs the server's nonce through AWS-LC Ed25519.
The connector uses async-nats' authentication callback, and the product does not enable that
driver's `nkeys` feature. The organization-owned NKey fork is consumed with default features
disabled: only its format codec is present, with no signing, hashing or random backend. The driver
fork exposes borrowed credentials parsing independently of nonce signing. Both dependencies are
pinned to immutable commits. The published `nkeys` signer remains an independent test-only
interoperability oracle and scenario fixture, outside the release product graph. This arrangement
adds no non-AWS-LC cryptography edge. Seed decoding clears both its intermediate record and its
returned bytes; neither the codec nor credentials parser includes secret values in refusals.

Review codec updates in the organization's NKey fork and merge them into `nervix-integration`.
When updating the upstream version, merge the chosen release into that branch. Run the
format-only and default/XKey test suites, then update the immutable Nervix pin and lockfile
together. [Maintained NKey branch](https://github.com/nervix-io/nkeys/tree/nervix-integration)

The signing operation lives in `nervix_crypto::ed25519`.
`crates/connectors/nats/src/client/authentication.rs` owns wire decoding and maps the boundary's
typed errors into the driver's authentication callback. The
pinned [aws-lc-rs Ed25519 implementation](https://github.com/aws/aws-lc-rs/blob/v1.19.0/aws-lc-rs/src/ed25519.rs)
marks signing as unsuitable for FIPS use. A customer assessing a deployment includes that signing
operation when using NKey or credentials-file authentication. Token authentication sends the
configured token without signing a nonce.

## P-256 Signing And Private-Key Ownership

`nervix_crypto::ecdsa` uses AWS-LC's `ECDSA_P256_SHA256_FIXED_SIGNING` and
`ECDSA_P256_SHA256_FIXED`. Each signature is exactly 64 bytes: the 32-byte unsigned big-endian
`r` followed by the 32-byte `s`. AWS-LC hashes the complete message with SHA-256 and obtains
its signing nonce from its system-seeded generator; the caller supplies neither a digest nor a
nonce. Verification retains the typed backend refusal for malformed keys/signatures and altered
messages.

Key generation and export return an unencrypted PKCS#8 v1 DER `Pkcs8PrivateKey`, whose maintained
AWS-LC document zeroizes its byte allocation on drop. `EcdsaP256KeyPair` owns the native key;
AWS-LC releases its private scalar through its cleansing allocator when the final native key
reference ends. Neither owner is cloneable or prints any key bytes in `Debug`. Callers borrowing
or copying private DER must protect and clear their own storage. Public extraction borrows the
backend's SEC 1 uncompressed point or returns its fixed-width `x` and `y` coordinates without
implementing another point encoder.

The boundary tests retain the complete P-256/SHA-256 section of the
[NIST CAVP FIPS 186-4 verification vectors](https://csrc.nist.gov/projects/cryptographic-algorithm-validation-program/digital-signatures),
including invalid signatures, changed messages and changed public keys. Registered bounded
properties cover message/signature bit changes and complete PKCS#8 round trips. These are algorithm
and representation checks; they do not claim a FIPS-qualified build.

Cross-build signatures check that the two AWS-LC builds agree in both directions. One P-256
signature of a fixed message under the committed test key was produced by the ordinary build and
another by the boundary's `fips` build; both are committed, and every build verifies both and
refuses each with a changed signature byte or message byte. Nervix CI runs that check on the
ordinary module and the licensing service's FIPS lane on the FIPS module, at the Nervix revision
the service pins. The [licensing protocol](./licensing-protocol.md#evidence) extends these vectors
to every signed licensing document. AWS-LC's ECDSA signatures are randomized, so
`just signature-vectors ordinary` and `just signature-vectors fips` each rewrite one build's
vectors, the FIPS build needing Go and CMake, and `just test-signature-vectors [ordinary|fips]`
verifies both builds' vectors on one build. A change to a signed document's shape rewrites and
commits both builds' vectors together.

## ML-DSA-65 Signing And Licensing Keys

`nervix_crypto::ml_dsa` uses the AWS-LC ML-DSA-65 signing and verification algorithms. It
generates and imports PKCS#8 private keys and borrows each public key in its 1,952-byte raw form.
The backend uses pure ML-DSA with an empty context and produces 3,309-byte signatures.
`nervix_crypto::jws` uses the [Nervix jsonwebtoken fork](https://github.com/nervix-io/jsonwebtoken)
with default features disabled and only `aws_lc_rs` enabled. The [licensing protocol](./licensing-protocol.md)
owns the RFC 9964 public JWK and protected-header profile, document shapes and trust policy.
The adapter installs the library's native AWS-LC provider once. If another caller installed the
process default before the boundary ran, initialization returns a typed refusal.
An exact permitted `unmodeled::sync::OnceLock` keeps only this process-initialization result;
it carries no licensing state or modeled protocol. Signing-key DER is owned by the maintained
library's zeroizing allocation and its `Debug` is redacted. Verification preserves the native typed
error beneath its context and disables generic JWT time/audience policy; callers supply their
own document validation.

The current cluster key signs the outer rotation request and the pending key signs its
challenge-bound possession proof. Exact signed request bytes are retained before transmission
because reconstructing a randomized proof would change its idempotency digest. A release awaiting
service confirmation retains its original key until confirmation, independently of later local
cluster rotations. These owners clear their private bytes on drop and redact them in diagnostics.

The consensus cluster identity stores its private DER in an owner that zeroizes on drop, alongside
the shared protocol's `PublicKey` and `KeyId`. Recovery re-derives both public values from each
private key. Observers receive a public projection. A leader coordinator receives `ClusterSigner`,
which wraps the existing `DocumentSigner`, exposes signing without key export, and prints only its
`kid` in `Debug`. The coordinator owns its leadership lifetime and supplies document limits and a
working-set reservation; signing runs on the bounded control executor with cancellation checks.
The maintained signer clears its owned private material. Raft persistence and replication carry
the identity; public backup archives carry only its source UUID as display metadata.

## Symmetric Encryption And Storage Keys

The boundary's symmetric operations serve storage encryption and the sealing of state inspection
continuations. The node's local key provider, `nervix-storage-keys`, was their first consumer.
[Storage Keys](storage-keys.md) owns the operator's key document, the replacement rules, the
derivation input and the metadata authority, and [State Tables](state-inspection.md#sealing)
owns the continuation's fixed input, associated data and layout; this section owns how the
boundary's operations behave.

A `Sealer` is the one owner that seals under its key. Its nonce is a zero 32-bit field followed by
a 64-bit big-endian invocation counter, the deterministic construction of SP 800-38D section
8.2.1, so no nonce repeats while one sealer owns the key. It refuses the invocation after 2^32,
the bound section 8.3 places on other constructions, and a plaintext longer than 2^39 - 256 bits.
A key is sealed by one sealer only: a value sealed on several nodes, or across restarts, takes a
key derived for it alone, such as the metadata authority's per-object header key derived from a
fresh 128-bit object identity, so no GCM nonce space is shared across nodes or restored clones.
Opening checks the full 128-bit tag; a value shorter than its tag, or one whose key, nonce,
associated data or bytes differ, is refused with a typed error and leaves no plaintext.

A `RandomNonceSealer` owns one key too, but takes each 96-bit nonce from AWS-LC's internal IV
generation, the construction the module's security policy approves for AES-GCM encryption outside
TLS, and returns the nonce to store beside the sealed value. It counts its invocations and refuses
the one after 2^32, the bound SP 800-38D section 8.3 places on random nonces, so a caller that seals
more derives a key of its next generation. A `Key` opens what it sealed. The state inspection
continuation codec is its consumer: each node derives its own key from the cluster's continuation
secret, its name and a random identity of its start, so no key is shared across nodes or starts.

Key wrapping takes 256-bit keys only, so the wrapped form is always 40 bytes; `aws-lc-rs` clears
its copy of the key-encryption key when each operation drops it, while the expanded AES key
schedule it builds on the stack is not cleared. Derivation places
the 32-bit counter before the caller's fixed input, as section 4.1 of SP 800-108r1 describes; the
caller's encoding of that input keeps two different inputs from deriving the same key. A derived
secret, an unwrapped key and every secret the provider reads are `SecretBytes`; buffers that held
encoded secrets are cleared after decoding, which leaves the copies the operating system, a file
cache, an environment block or a command line keep outside Nervix's control.

The offline `storage-keys metadata` commands of `nervix-cli` use the same operations. A local
wrapping key wraps the 32-byte metadata secret with key wrapping, a fresh secret and the random name
of the file a document is staged in come from AWS-LC's random generator, and each wrapped document's
binding is a 256-bit derivation from the secret under the storage keys' purpose 5, over the scope
and the authority that wrapped it. [Storage Keys](storage-keys.md#protecting-the-metadata-secret)
owns the document, its binding and the authorities' contract; an authority that a key service
provides wraps through its own service, and the binding authenticates the scope and the authority
whatever the service binds itself.

An AWS KMS key wraps inside AWS KMS: `GenerateDataKey` draws a fresh secret there, and `Encrypt` and
`Decrypt` wrap and open it under the key the document records. The encryption context each request
carries is the boundary's SHA-256 of the association, so AWS KMS binds the ciphertext to the scope
and the authority too. The AWS SDK signs each request with SigV4 through `aws-sigv4`, whose
HMAC-SHA-256 and SHA-256 run outside AWS-LC ([Inventory Outside AWS-LC](#inventory-outside-aws-lc)),
and sends it over TLS on AWS-LC through its Smithy client, a driver-owned configuration ([Outward TLS
Policy](#outward-tls-policy)). Which service performs the wrapping, a FIPS endpoint or another, is the
provider's `endpoint` and region, the customer's choice ([Customer connector
uses](#customer-connector-uses)).

Azure Key Vault wrapping uses RSA-OAEP-256 at that service. Nervix generates the metadata secret
through AWS-LC and sends it to the trusted vault over TLS. The Azure Identity SDK obtains the
credential, and its transport and the vault connection use the Nervix outbound TLS policy.
The wrapped document's binding authenticates the exact vault key version and tenant. The
offline CLI never uses the key identifier in a document as a network destination.

HashiCorp Vault Transit wrapping uses the provisioned `aes256-gcm96` key at that service: Transit's
`datakey/plaintext` operation generates a fresh metadata secret, and `encrypt` and `decrypt` wrap and
open an existing one, so the secret travels to the configured Vault address over TLS. That HTTPS
client takes the Nervix outbound TLS policy and trusts only the certificate authorities of the
provider's declared CA file. The request body and answer that carry the secret, and the token, are
held in buffers that never grow and are cleared when dropped; the copies the HTTP and TLS stack makes
are outside that reach. The wrapped document's binding authenticates the key's mount and namespace,
and a document never names a network destination.

Google Cloud KMS wrapping uses `GOOGLE_SYMMETRIC_ENCRYPTION` at that service. Nervix generates the
metadata secret through AWS-LC and sends it to the configured Cloud KMS endpoint over TLS within the
outward policy. The workload's token comes from its metadata server over that server's link-local
plain HTTP endpoint, or the operator supplies a short-lived token; neither carries key material.
Encrypt and Decrypt bind the document's scope and authority as additional authenticated data, and
the wrapped document's binding authenticates the CryptoKeyVersion Encrypt reported. The offline CLI
reaches only the endpoint its configuration names.

## Classification Register

A site that uses a non-approved hash records its non-security purpose where it is written, and this
register lists it with the site and the hash. A BLAKE3 operation, import or field records a Rustdoc
line beginning `Non-security BLAKE3:` followed by its reason. The stable source parser reads that
comment as a `doc` attribute. Ordinary body comments, string contents, empty reasons, and comments
on crates, modules, implementations, structs or enums do not classify their children. Nested items
and fields require their own reasons. The classification applies only to BLAKE3; it cannot excuse
another counted algorithm, entropy source or TLS-provider installation.

```rust
/// Non-security BLAKE3: checks transfer consistency; the interconnect authenticates the peer.
fn checkpoint_checksum(bytes: &[u8]) -> blake3::Hash {
    blake3::hash(bytes)
}
```

Review establishes the truth of the reason. The parser checks its written form and lexical owner,
not the threat model. A new security purpose moves that operation to the boundary's SHA-256 rather
than keeping its non-security classification.

All current authored BLAKE3 operations have the following non-security purposes. Classification
preserves their digest bytes, ordering, prefixes and stored representations.

| Owners | Purpose and trust boundary |
| --- | --- |
| `crates/backup/src/section.rs`: `SectionDigester` | Detect section corruption and mismatches against the manifest. The manifest is in the same archive, not a signature or trusted statement of origin. |
| `crates/client-core/src/backup.rs`: `DownloadFile`; `crates/web-console/src/backup_dialog/archive_download.rs`: `ArchiveReceipt` | Check download consistency against the selected server's summary. Session authentication and the configured transport establish the connection's trust. |
| `crates/client-core/src/restore.rs` and `crates/web-console/src/backup_dialog/restore_stream.rs`: `measure_archive` | Bind a restore attempt to the operator-selected file's bytes. The digest does not authenticate the file or authorize a restore. |
| `src/resource.rs`: archive staging, bundle construction, extraction and manifest checksums | Identify immutable content and detect mismatched copies. The authenticated user and committed catalog own the upload; the interconnect authenticates replicas. Archives and manifests are not signed. |
| `src/runtime/snapshot_staging/{writer,encoding,ordered,volume,assembly}.rs` | Identify and measure an immutable staged artifact, a part of one, or a checkpoint a node writes into its own store, for its selected checkpoint or archive section, and check that every run that encodes one checkpoint gives the same bytes. Staging ownership and the selected descriptor determine where it belongs. |
| `src/runtime/snapshot_staging/test_area.rs`: `written_in_order` | Check in tests that a checkpoint written without a file is described by the digest of the bytes it wrote. The test owns both sides. |
| `src/runtime/reorderer_state/fixture.rs`: `ReordererCopy::into_bytes` | Check in tests that a staged copy of held rows reads back as the bytes its artifact recorded. The fixture owns both sides. |
| `src/runtime/published_processor_state_inspection/key_order.rs`: `DeduplicatorKey::digest`, `ReorderKeyPart::write_to` | Name and order the remembered keys a deduplicator's branch first saw at one time, so a read of its state can go on behind one of them. The digest neither hides a key's values nor proves where they came from. |
| `src/runtime/checkpoint_server_fixtures.rs`: `CheckpointServer::description` | Describe in tests the checkpoint one node serves, so the node that reads it can check what arrived. The fixture owns both sides. |
| `src/runtime/state_checkpoint_transfer.rs` and `src/runtime/kafka_offset_transfer.rs`: `encode_offsets` | Compare fetched bytes with the exact descriptor selected over the authenticated interconnect. Peer and placement admission are independent. |
| `src/runtime/state_store/{generation,checkpoint_reader,checkpoint_stream,copies,shared_snapshot,restored_uploads,backup}.rs` | Check segmented checkpoint consistency against node-owned metadata during reading, publication, receipt and restore, and name each chunk set by its digest so two copies of one revision never share chunks. The database and installation authority select the generation, and the authenticated interconnect delivers a received copy's description; the digest does not authenticate an adversarially rewritten store. |
| `crates/models/src/schema_fingerprint.rs` and `src/registry/graph.rs` | Identify schema-dependent state and domain-start generations. Configuration admission and schema validation happen independently. |
| `crates/models/src/window_model_digest.rs` | Identify a canonical window definition for state matching, not authorize it. |
| `crates/models/src/quiesce/impact.rs`: `BranchKeyFingerprint` | Identify a typed branch and derive its partition seed. The fingerprint neither encrypts nor authenticates branch values. |
| `crates/models/src/command.rs`: `CommandExecutionReference::derive_step`; `src/runtime/wasm_guest_state_reset.rs` | Derive bounded deterministic statement/reset identities. Command ownership and the selected branch/generation scope the operation; the digest is not a credential or secret capability. |
| `crates/models/src/udf.rs` and `crates/nervix-roto/src/lib.rs` | Identify admitted UDF source and check stored source/hash consistency. Declaration, compilation and execution policy decide what may execute; the hash is not a code signature. |
| `crates/consensus/src/transaction.rs` and `src/application/command_execution.rs` | Detect changed repetitions of an authenticated owner's request. Owner identity, reference admission and password verification are separate checks; digest equality grants no authority. |
| `crates/consensus/src/transaction_report.rs`, `src/application/transaction.rs`, `src/registry/execution_revision.rs` and `src/registry/ownership_fingerprint.rs` | Identify topology, planning inputs, scheduled revisions and the ownership of one unit for deduplication, freshness and predecessor matching in the trusted control plane. |
| `src/registry/partition_topology.rs`: `source_specs`; `crates/models/src/partition_topology.rs`: `PartitionSourceFingerprint` | Pin broker observations to their typed client and locator configuration. This freshness identity authenticates no peer and grants no source access. |
| `src/application/{configured_choices,session_service}.rs` | Bind a page to its query, candidates and configuration revision. Cursors check freshness; authentication and candidate selection run independently. |
| `src/registry/ingestor_plan.rs` and `src/application/session/consumers.rs` | Detect changes to a client endpoint's schema and execution contract. Authentication, domain generations and endpoint admission remain separate. |
| `src/application/tls.rs` | Detect changes to operator-owned certificate/key files. Rustls validates and uses the material; the fingerprint does not validate certificates or authenticate peers. |
| `src/domain_clock_authority.rs` | Choose a clock authority deterministically from admitted live identities. Membership and clock authority validation are separate. |
| `src/application/subscription.rs`: `SubscriptionSampler::passes` | Distribute sampling draws from a sequence and branch key. This is not security randomness or an access-control decision. |
| `src/runtime/window_accumulator/sketches.rs`: `HyperLogLog::admit` | Distribute values into sketch registers for approximate cardinality. |
| `src/registry/scheduler.rs`: `RandomAssignmentPlanner`; `crates/consensus/src/storage/generators.rs`; `src/runtime/state_store/store_properties.rs`: `GeneratedCheckpoint::metadata` | Deterministic test placement and controlled generated fixture bytes, not security randomness. |

An archive or resource checksum is not a tamper-proof seal. Someone able to replace both the data
and its checksum can construct a different, self-consistent input. Parsing, path and quota checks,
authenticated command ownership, and transport security retain their own contracts. Operators
establish the provenance of files they restore. No current BLAKE3 operation requires a
security-digest migration under this trust model.

Runtime checkpoint digests also identify retained Kafka start offers and immutable pending-seed
projections. Their purpose is non-security content checking: detecting changed, truncated or
mismatched transfer bodies inside authenticated node requests. The existing checkpoint digest
owner computes and verifies them under bounded execution and memory admission.

The inferencer model identity in `src/registry/execution_revision.rs` uses the boundary's SHA-256
over the resource, pinned version, file, state declaration (`STATE SCHEMA`, `INITIALIZE` and
`SAVE`) and the `INPUTS` bindings that read state. This is a non-security
cache and placement identity; it neither authenticates model contents nor authorizes a resource.
The vocabulary carries only the resulting `InferencerModelFingerprint` bytes.

The expression function `md5()` in `crates/nervix-vm/src/runtime.rs` is a non-security checksum
over UTF-8 text. It establishes no authenticity, authorization or collision-resistance guarantee;
expressions needing collision resistance use the boundary-backed `sha256()` function.

The expression function `xxh3_64()` in `crates/nervix-vm/src/bytes.rs` is the non-cryptographic
XXH3 hash with seed zero, for partitioning, bucketing and change detection over the bytes an
expression supplies. It establishes no authenticity, authorization or collision-resistance
guarantee either; such expressions use `sha256()`.

A hasher that only selects hash-table buckets inside one process produces no digest and is outside
this register, such as the SipHash of the standard `HashMap` and `DefaultHasher`.
`crates/client-ruby/src/value_object.rs` uses `DefaultHasher` that way for Ruby `Hash` buckets over
public metadata, and its site records that the value is never a digest or identity.

The maintained format-only [NKey fork](https://github.com/nervix-io/nkeys), called by
`crates/connectors/nats/src/client/authentication.rs`, uses CRC-16/XMODEM only to detect transcription
errors in a seed or public-key encoding, as the [NATS nkeys format](https://github.com/nats-io/nkeys/blob/main/strkey.go)
requires. It makes no authenticity decision from the checksum; AWS-LC signs the server nonce.

The storage keys' Google Cloud KMS authority, in
`crates/storage-keys/src/provisioning/google_cloud_kms/answer.rs`, computes CRC-32C (Castagnoli)
through the maintained `crc` crate over the data each Encrypt and Decrypt request sends and each
answer returns, as [Cloud KMS's data integrity
guidelines](https://cloud.google.com/kms/docs/data-integrity-guidelines) ask. Its purpose is
non-security: it detects data damaged between the client and Cloud KMS, and a mismatch is tried
again or refused. Cloud KMS's authenticated encryption, bound to the document's scope and authority
as additional authenticated data, and the wrapped document's binding, an AWS-LC HMAC-SHA-256
derivation, authenticate. The site records this purpose.

`tests/web_console_restore_faults/unrecorded_failure.rs` uses BLAKE3 only to check that its controlled
test-generated archive bytes match the captured restore start. The fixture owns both inputs and
makes no authenticity or authorization decision. This test site is outside the authored product-use
scope of the check below.

## Inventory Outside AWS-LC

The product graph is what the release image builds: `nervix-server` for
`x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, with its normal and build dependencies.
Each row names cryptography that graph implements outside AWS-LC, the path that brings it from
`nervix-server`, and the purpose of the use. The inventory describes what ships. The
[release review](#fips-release-security-services) also accounts for the packaged executables and
their linked and loaded libraries. Customers assess the security operations their connector
settings select.

Nervix's own crates bring:

| Crates | Path | Use | Purpose |
| --- | --- | --- | --- |
| `md5` | `nervix-vm` | The expression function `md5()` | Non-security checksum |
| `blake3` | `nervix-server`, `nervix-backup`, `nervix-consensus`, `nervix-models`, `nervix-roto` | Content checks, identities, fingerprints, sampling and sketches recorded above | Non-security |

Libraries bring:

| Crates | Path | Use | Purpose |
| --- | --- | --- | --- |
| `sha1`, `sha2`, `hmac`, `pbkdf2`, `md-5` | `nervix-connector-mongodb` → `mongodb` | SCRAM-SHA-1 and SCRAM-SHA-256 authentication | Security |
| `sha2`, `hmac`, `md-5` | `nervix-connector-postgres` → `sqlx` → `sqlx-postgres` | SCRAM-SHA-256 and MD5 password authentication | Security |
| `hkdf`, with `hmac` | `sqlx` → `sqlx-postgres` | Advisory-lock keys derived from lock names | Non-security |
| `sha2` | `sqlx` → `sqlx-core` | Migration checksums | Non-security |
| `sha1`, `sha2` | `nervix-connector-mysql` → `mysql_async` → `mysql_common` | `mysql_native_password` and `caching_sha2_password` authentication | Security |
| `sha2`, `hmac` | `nervix-connector-sqs` → `aws-config` → `aws-runtime` → `aws-sigv4`; `nervix-storage-keys` → `aws-sdk-kms` → `aws-runtime` → `aws-sigv4` | SigV4 request signing: SQS requests, and the AWS KMS requests of `nervix-cli`'s offline `storage-keys metadata` commands | Security |
| `sha1` | `nervix-connector-sqs`, `nervix-storage-keys` → `aws-config` | SSO token cache file names | Non-security |
| `sha1`, `sha2`, `hmac`, `rsa` | `nervix-connector-iceberg` → `opendal` → `reqsign-core`, `reqsign-azure-storage`, `reqsign-google` | Object-storage request signing: S3 SigV4, Azure Shared Key and client certificates, and GCS service-account keys | Security |
| `sha2`, `rsa` | `nervix-connector-bigquery` → `reqsign-core`, `reqsign-google` | Signing with service-account keys in the library. The BigQuery sign-in calls only its metadata-server and impersonation steps, which sign nothing | Security |
| `sha1` | `opendal` → `reqsign-aws-v4` → `reqsign-aws-core` | SSO token cache file names | Non-security |
| `sha2`, `aes`, `cbc`, `pbkdf2`, `scrypt`, with `hmac` and `salsa20` | `reqsign-core` → `rsa` → `pkcs8` → `pkcs5` | Encrypted PKCS#8 private keys, and RSA's own digests | Security |
| `md-5` | `opendal` → `opendal-core`, `opendal-service-s3` | `Content-MD5` request headers | Non-security |
| `aes-gcm`, with `aes`, `ctr`, `ghash` and `polyval` | `nervix-connector-iceberg` → `iceberg` | Parquet modular encryption in the library | Security |
| `ring` | `nervix-connector-iceberg` → `parquet` | Parquet modular encryption in the library | Security |
| `des`, `rc2`, `cbc`, `hmac`, `sha1`, `sha2` | `nervix-connector-rabbitmq` → `lapin` → `amq-protocol` → `amq-protocol-tcp` → `tcp-stream` → `p12-keystore` | PKCS#12 client identities | Security |
| `sha1` | `tokio-tungstenite` → `tungstenite` | The WebSocket handshake's accept key | Non-security |
| `sha2` | `nervix-roto` → `roto` → `cranelift-codegen`; `nervix-wasm` → `wasmtime` → `wasmtime-environ` | Compilation cache keys and artifact checksums | Non-security |
| `chacha20`, `rand_chacha` | `rand`, through `chitchat`, `pulsar`, `apache-avro` and other libraries | The default generators of `rand` | Depends on the caller |

Native libraries that a crate of the graph builds from source are outside the count, which reads
crate names. librdkafka takes its TLS, the HMAC of SASL SCRAM and the signatures of OAUTHBEARER
client assertions from the product's one AWS-LC, the FIPS module in the FIPS build, and libcurl,
which librdkafka uses for OAUTHBEARER token requests, takes TLS and randomness from rustls on
`aws-lc-rs`. They also bring:

| Code | Path | Use | Purpose |
| --- | --- | --- | --- |
| `rd_jitter`, librdkafka's `rand_r` generator seeded from the clock and the thread | `nervix-connector-kafka` → `rdkafka` → `rdkafka-sys` | SASL SCRAM client nonces | Security |
| MD5, SHA-256, SHA-512/256 and HMAC built into libcurl | `rdkafka-sys` → `curl-sys` | HTTP Digest authentication and AWS SigV4 signing | Security code present in the library. Librdkafka's token client does not request those modes. |

## The Check And The Count

`just ratchet`, which `just validate` and CI's checks run, holds both parts of the rule. Authored
uses of cryptography outside AWS-LC are refused outright. The product graph's dependency edges onto
other cryptography are the `non_aws_lc_crypto` count, held at or below its entry in
`debt-baseline.json` as [Architecture Rules And The Debt Ratchet](architecture-enforcement.md)
holds every count.

**Authored uses.** The stable source parser reads every authored product file, inactive
configurations included; the analysis configuration `nervix_lint` and its expectations hide nothing
from it. It skips test-only items, in-crate test files and test directories, and `tools/` and the
`arbitrary`, `benchmark`, `model-harness` and `test-environment` crates. A site is a name a `use`
declaration imports, an `extern crate` item, or a path of two or more segments, inside a macro or
outside one, that names:

- the `argon2`, `sha1`, `sha2`, `hmac` or `pbkdf2` crate, anywhere;
- the `blake3` crate, unless the operation, import or field records the non-security purpose
  described in the [classification register](#classification-register);
- outside `crates/crypto`, the boundary's own directory: the `getrandom` crate, the
  operating-system generator `OsRng` of `rand_core` or of a crate that re-exports it, or
  `default_provider` in `aws_lc_rs` or in `rustls::crypto::aws_lc_rs`.

The first segment of a path is resolved through the imports and crate renames of its scope,
including what an enclosing module declares and a `self::` or `super::` path reaches, so a rename
does not hide a use. A glob import counts when it can bring a counted item into scope. Inside a
macro, whose tokens need not parse as Rust, each path joined by `::` counts once, at its first
segment, and a `$crate` path belongs to the macro. A one-segment name counts where its import names
it. The parser resolves no type, trait or cross-file re-export: a `crate::` path stays local, and a
use that reaches a counted crate only through another file's re-export counts at that re-export.

Every such site fails `just ratchet`, whatever the counts are. The failure lists each site's file,
line and source line and names the boundary as the repair, and the gate writes no baseline. Authored
uses reached zero during the FIPS preparation, and this check then replaced their part of the
count, so no baseline entry admits one: a site is a defect to repair before the change lands, never
debt to record.

**Product dependencies.** The gate reads Cargo's resolved graph of `nervix-server` for both release
targets with `cargo tree`, which resolves features for the product alone, as the release build does.
Each normal or build dependency edge onto a crate on the list is one site, so a further dependent of
a crate the product already links counts too. The list, declared once in `nervix-ratchet gate`,
names crates implementing digests, message authentication, key derivation and password hashing,
ciphers and authenticated encryption, public-key algorithms and cryptographic random generators, and
complete cryptography libraries such as `ring` and OpenSSL. Crates that only define traits or
encodings, the entropy interfaces `getrandom` and `rand_core`, and non-cryptographic checksums are
not on it. AWS-LC is not on it either; a second copy of it is a defect, not debt. These edges are
the whole `non_aws_lc_crypto` count. It stays a count, not a refusal, until the FIPS migration and
the connector epics move each path onto AWS-LC, and a change may lower it but never raise it.

The gate therefore refuses a product graph that does not link exactly one AWS-LC module: one
`aws-lc-sys`, or the FIPS module's `aws-lc-fips-sys`, in one version across both release targets.
An `aws-lc-rs` upgrade onto `aws-lc-sys` 0.48 that leaves the fork on 0.47 links two modules, and so
does `aws-lc-sys` beside `aws-lc-fips-sys`. The refusal names each module with the packages that
link it, so it says which dependency brought the second one, and no count or baseline admits it. A
graph without a module is refused too, since the product's cryptography comes from AWS-LC and such
a graph was not read correctly.

The gate reads the FIPS build as well: the same graph with `nervix-server`'s `fips` feature, for
both release targets. Cargo's features are additive, so that graph still holds `aws-lc-sys`: rustls
and rustls-webpki enable `aws-lc-rs`'s ordinary backend beside its FIPS one. Each crate that links
AWS-LC decides what is linked. `aws-lc-rs`, the boundary and the Kafka fork's `rdkafka-sys` each
select `aws-lc-fips-sys` under their `fips` feature and reference `aws-lc-sys` nowhere else, so its
library never reaches a link. The gate therefore refuses a FIPS graph unless it resolves exactly
one version of `aws-lc-fips-sys` and at most one of `aws-lc-sys`, and every package that depends on
either crate is one of those selectors, with its `fips` feature enabled on both release targets and
a dependency on `aws-lc-fips-sys`. A new crate that depends on `aws-lc-sys`, a selector whose `fips`
feature the build leaves off, or a second version of either crate is refused with the packages
concerned. The selectors are declared once in `nervix-ratchet gate` beside the module names. The
[FIPS images](#fips-images) check the same outcome in the executables the build links.

`just ratchet --show non_aws_lc_crypto` lists every counted edge, pointing at the dependent's
`Cargo.lock` entry. `tools/nervix-lint/ratchet` tests pin the check, the count and the gate: an
authored site fails the gate with its location and source line and cannot rewrite the baseline, the
count holds only graph edges, an added dependency on `sha2` or `argon2` and a dependency that brings
`ring` each add a site, and a second AWS-LC module is refused, whether a second version, the FIPS
crate beside the default one or a module that differs on one release target. Their FIPS-build
fixtures pass a graph that selects the FIPS module through every linking crate and refuse a crate
that links the ordinary module, misaligned versions, a missing FIPS module and a selector without
`fips` on one release target, and the registered `typed-gate-product-graph` property checks that
every generated tree's edges and features are read back exactly. Source fixtures in
`tools/nervix-lint/report` cover imports, renames, globs, `self` and `super` paths, inactive
configurations, the `nervix_lint` configuration and its expectations, macros, the boundary, tooling
paths and look-alikes, and the registered `typed-non-aws-lc-crypto` property checks every generated
authored location and the complete source and site representations.

## The FIPS Migration

The migration selects the FIPS module underneath the boundary and qualifies its use in the
services Nervix controls:

1. **Links the FIPS module.** Done: `nervix-server`'s `fips` feature enables the boundary's
   `fips` feature, for `aws-lc-rs` on `aws-lc-fips-sys`, the rustls FIPS provider and its native
   digest, and the Kafka connector's, whose `rust-rdkafka` fork builds librdkafka, and the Rustls
   backend of the libcurl beneath its OAUTHBEARER token requests, on that same `aws-lc-fips-sys`.
   The fork's `fips` backend takes precedence over its `aws-lc` one, as `aws-lc-rs`'s does. The FIPS
   build links one module, `aws-lc-fips-sys`, which [the gate](#the-check-and-the-count) holds
   across its graph and the [FIPS images](#fips-images) in every executable they ship.
2. **Adds the toolchain.** Done for the image builder: `aws-lc-fips-sys` builds AWS-LC's FIPS module
   from source, which needs Go beside CMake, Perl and a C toolchain on every host that builds a
   release image, as `just test-signature-vectors fips` does locally. The crate builds the module
   with its own options and the image builder's clang, not by its security policy's section 11.1
   method; a claim rests on the assumption, recorded in [FIPS Module Claims](#fips-module-claims),
   that this build is an accepted installation of the validated module. A build option that changes
   the compiled module further, such as that crate's size-optimized build, may void its validation.
3. **Qualifies TLS on Nervix services.** The interconnect enforces its fixed provider and peer
   credential policy. The release review covers the native session, administration, web console
   and licensing connections, including how their owners refuse an unqualified policy or
   connection before it takes effect. Reviews of the resolved policy check the actual algorithms
   and signature schemes used by each service.
4. **Accounts for product security operations and shipped dependencies.** The
   [release service inventory](#fips-release-security-services) requires evidence for Nervix's own
   sign-in, licensing, storage and other security operations. It also identifies shipped code
   used in customer connector configurations. The [customer connector assessment](#customer-connector-uses)
   covers the settings and external services the customer uses.
5. **States the certificate's scope.** A FIPS 140-3 certificate validates one module source on the
   operational environments it lists. [FIPS Module Claims](#fips-module-claims) records the
   module, the certificates and the release images, and decides what each release and each
   deployment may claim: the tested environment, a port under the Management Manual's porting
   rule, or nothing. A deployment the check does not admit runs the approved algorithms but claims
   no validated module. `provider::module_mode` reports `ModuleMode::Fips` on the FIPS module.

Until then, the ordinary build is preparation and the FIPS build makes candidates, neither with a
FIPS-validation claim.

## FIPS Module Claims

A FIPS 140-3 certificate validates one module, built from one source, on the operational
environments its security policy lists. `tests/fips-module.toml` records what a Nervix FIPS image
may claim about the AWS-LC module it embeds, and `scripts/fips_module.py` decides each claim from
it. Nothing else states a claim: an image or deployment the check does not admit claims no
validated module, even while it runs the approved algorithms.

### The Manifest

| Entry | What it records |
| --- | --- |
| `[module]` | The `aws-lc-fips-sys` version and the checksum `Cargo.lock` records for it, the AWS-LC commit the crate bundles, the version string the module reports, its static linkage, the crate's symbol prefix, how the crate builds it, the build settings an approved build requires and those it forbids, and the assumptions a claim for that build rests on |
| `[[certificate]]` | Each CMVP certificate that could cover the module: its status, validation and sunset dates and caveat, the exact sources it lists (commit and source-archive checksum, with the advisories that affect each), and the operational environments its security policy lists as tested |
| `[[advisory]]` | Every advisory of `aws/aws-lc` that names an AWS-LC-FIPS version, with whether it affects the pinned module, does not, or is fixed in it, and the fix commit |
| `[[assumption]]` | What a claim rests on where only AWS, the certificate holder, or atsec, the lab, can settle the question: the statement, its basis, what argues against it, its status (`assumed`, `confirmed` or `refuted`, with the answer's party, date and reference) and the task that tracks its confirmation |
| `[recheck]` | When the certificates and advisories were last read from their public sources, the sources, what they showed, and how old a recheck a release may rely on (`max_age_days`) |
| `[port]` and `[operator]` | The porting rule with its caveat, and what the operator of a deployment must do |
| `[[target]]` | Each image a claim is for: its Dockerfile stage, platform, operating system, accelerator, and whether its build enables the FIPS module |
| `[[host_os_confirmation]]` | Written confirmations from AWS or atsec that an Amazon Linux 2023 container on a host running another operating system counts as Amazon Linux 2023 |

`just validate-fips-module`, which `just validate` and CI's checks run, holds the manifest to the
repository: `Cargo.lock` must select exactly the pinned crate version and checksum, the symbol
prefix must follow that version, the boundary's `provider::FIPS_MODULE_VERSION`, which a FIPS
server verifies at startup, must be the pinned version string, each target must name a stage its
Dockerfile defines, and the crate's source, when Cargo has downloaded it, must bundle the pinned
commit (`package.metadata.aws-lc-fips-sys.commit-hash`). A change of the crate therefore updates
the manifest and the boundary in the same change: version, checksum, bundled commit, version string
and prefix, with a new recheck. A new certificate or certificate update, an advisory and an answer
from AWS or atsec are recorded in the manifest when they arrive, and a change of an image's
Dockerfile, stage or operating system updates its target in the same change.

### FIPS Images

`just docker-build-fips` builds the CPU FIPS image for linux/amd64 or linux/arm64, and
`just docker-build-cuda-fips` the CUDA one for linux/amd64, from the `cpu-fips` and `cuda-fips`
stages of `Dockerfile.al2023` that the manifest's targets name. Their builder compiles the server,
each of its CPU-dispatch payloads and the CLI with the `fips` feature and
`AWS_LC_FIPS_SYS_USE_SYSTEM=0`. It refuses to produce the image unless each of them links
`aws-lc-fips-sys` alone and the dispatch loader and the formatter, which do no cryptography, link
no AWS-LC module. It records how the module was built in `/usr/share/nervix/fips/build.toml`: the
crate version and checksum, and every `AWS_LC_FIPS_SYS_*` setting the crate's build script
reported reading, with the value the build set. Beside `org.opencontainers.image.revision`, the
image carries the labels `io.nervix.crypto.module`, the crate and its version such as
`aws-lc-fips-sys 0.14.4`, and `io.nervix.fips.qualification=candidate`. The image stays a
candidate until release qualification, and no label claims a validated module.

The inspection reads each executable's symbols with `nm` and its dynamic section with `readelf`. An
executable links a module when it defines that module's prefixed symbols, `aws_lc_fips_0_14_4_` for
`aws-lc-fips-sys` 0.14.4 and `aws_lc_0_47_0_` for `aws-lc-sys` 0.47.0. It is refused when it links a
module other than its build's or two modules, when it defines libcrypto functions such as
`EVP_EncryptInit_ex` or `RAND_bytes` globally without AWS-LC's prefix, which another statically
linked libcrypto does, or when its dynamic section names a libssl, libcrypto or AWS-LC library. A
FIPS executable must also define the module's prefixed `awslc_version_string` as `T`, linked into
the executable. `just fips-image-inspect <image> [fips|ordinary]` runs the same inspection on any
built image, which makes a wrong or mixed build reproducible: a build that enables only the
boundary's `fips` feature links both modules and is refused, and an ordinary image passes only as
`ordinary`.

`just fips-image-evidence <image> <target> <output>` writes the image's evidence for the [release
check](#releases). Docker gives its digest, platform, revision label and build date, the image its
operating system and its module's build record. For every executable that links the module, the
evidence records the version symbol and what the executable itself reports through its
`crypto-module` command when it runs in the image. For the CUDA image it adds the CUDA and cuDNN
package versions and ONNX Runtime's library version. The recipe refuses an image whose executables
do not link the FIPS module alone, and evidence the release check would find incomplete.
`just fips-image-sbom <image> <output>` writes the image's software bill of materials as SPDX JSON
with a pinned syft release: its Amazon Linux packages and the Rust crates `cargo auditable` records
in each executable.

### Releases

`just fips-module-release <date>` judges every target for a release on that date; `--target`
judges fewer, `--image` supplies each image's evidence and `--json` gives every reason a stable
kind for tools. A target may claim the validated module only when all of these hold:

1. **The source is certified.** An active certificate for the module's linkage, between its
   validation and sunset dates, lists the exact commit and version string the module is built
   from. The version string alone does not identify a source: three `aws-lc-fips-sys` releases
   bundle different commits that all report "AWS-LC FIPS 4.2.0".
2. **No advisory affects it.** A certified version an advisory affects is never pinned to obtain a
   certificate number: the manifest is refused when an advisory is called fixed for a module pinned
   to a source the certificate records it affects.
3. **The recheck is current.** The certificates and advisories were rechecked no later than the
   release date and at most `max_age_days` before it.
4. **The operating system is listed.** The target's operating system is one the certificate lists.
5. **The build enables the FIPS module, the approved way.** The image's evidence records the
   crate's build settings: `AWS_LC_FIPS_SYS_USE_SYSTEM=0`, without which the crate links an AWS-LC
   FIPS installation it finds through `OPENSSL_DIR` or pkg-config instead of building the pinned
   source, and none of the settings that change the compiled module or replace it: a
   size-optimized module, no assembly, no CPU Jitter entropy source (the module's validated one), a
   sanitizer, unprefixed symbols or a system installation.
6. **No assumption is refuted.** A claim that rests on an open assumption names it.
7. **The image is identified completely.** Its evidence, a TOML file, records:

   | Field | Meaning |
   | --- | --- |
   | `target`, `image`, `digest` | The manifest target, the image reference and its `sha256:` digest |
   | `platform`, `os_id`, `os_version_id` | The image's platform and its `/etc/os-release` `ID` and `VERSION_ID`, each matching the target |
   | `revision`, `built_on` | The full Nervix revision it was built from, and the build date, no later than the release |
   | `[module]` `crate_version`, `crate_checksum`, `build_settings` | The crate the build's `Cargo.lock` selected, matching the manifest, and every `AWS_LC_FIPS_SYS_*` setting its build script reported, with its value |
   | `[[executable]]` `path`, `version_symbol`, `approved_mode`, `reported_version` | For every executable that links the module, each CPU-dispatch payload of the server and the CLI: the `nm` type of the prefixed `awslc_version_string` (`T`, linked into the executable), whether it started in approved mode with its self-tests and integrity test passed, and the version string it reported |
   | `[accelerator]` `kind`, `cuda`, `cudnn`, `onnxruntime` | The CUDA image's runtime libraries; a CPU image records none |

   These stand in for the checks section 11.1 of the security policy names: `bssl isfips`
   printing 1, which needs the `bssl` tool the crate does not build, `awslc_version_string`
   reporting the certified version, and `nm` showing the version symbol as `T`.
   `just fips-image-evidence` records this evidence for each [FIPS image](#fips-images).

### Deployments

`just fips-module-deployment <date> <image evidence> <host evidence>` classifies one deployment of
a released image. It applies every release condition, then the host's evidence:

| Class | Where | What it claims |
| --- | --- | --- |
| `tested` | An Amazon Linux 2023 host running directly, with no hypervisor, on a machine type the certificate lists, of that machine's architecture | The module on an operational environment the certificate lists |
| `ported` | An Amazon Linux 2023 host on any other general-purpose x86-64 or Arm64 platform, or under a hypervisor | The module ported under FIPS 140-3 Management Manual 7.9.2, which keeps a Level 1 software module compliant "on any general-purpose platform/processor that supports the specified operating system listed on the validation entry", with its caveat: "The CMVP makes no statement as to the correct operation of the module or the security strengths of the generated keys when ported and executed in an OE not listed on the validation certificate." |
| `ported-with-confirmation` | A host running another operating system that a recorded written confirmation from AWS or atsec names | The port, resting on that confirmation, with the same caveat |
| no claim | Anything else, with every reason | Nothing |

A container shares its host's kernel, so the class follows the host's operating system as well as
the image's. A CUDA host's NVIDIA driver is recorded but does not change the class: the GPU
performs no module service. The host evidence, a TOML file, records:

| Field | Meaning |
| --- | --- |
| `image_digest`, `recorded_on` | The digest of the image the host runs, matching the image evidence, and when the host was recorded, no later than the date judged |
| `os_id`, `os_version_id`, `kernel` | The host's `/etc/os-release` `ID` and `VERSION_ID`, and `uname -r` |
| `architecture`, `processor` | `uname -m`, `x86_64` or `aarch64`, and the processor model `lscpu` reports |
| `platform` | The machine type, such as the EC2 instance type from the instance metadata service |
| `hypervisor` | What `systemd-detect-virt` reports: `none` on bare metal |
| `tracing_tools_absent` | The operator's attestation that ptrace, gdb, strace, ftrace, systemtap and userspace live patching are not used in the operational environment; the security policy (section 6.2) says their use means the module runs in a non-validated environment |
| `nvidia_driver` | The driver version `nvidia-smi` reports; required for the CUDA image |

### Assumptions

Where only AWS or atsec can settle a question, the manifest records an assumption rather than
waiting for an answer, and every claim that rests on one names it. `crate-build` assumes that a
module `aws-lc-fips-sys` builds from its unmodified bundled source with `FIPS=1` and its own
options, compiled by clang 23 with linux/arm64 cross-compiled on linux/amd64, is the validated
module installed as the certificate's caveat requires. AWS presents the crate as the way to embed
the module; against it, section 11.1 builds natively on Amazon Linux 2023 with its gcc toolchain,
and the Management Manual (7.9.2) lets a user recompile a validated module only by the security
policy's methods "without modification". `password-verifier` assumes that AWS-LC's PBKDF
service, called within the conditions under which its service indicator approves it, covers
hashing and checking the passwords of the users of an application that embeds the module, as SP
800-63B-4 section 3.1.1.2 has a verifier do. FIPS 140-3 Implementation Guidance D.N, Additional
Comment 2, reads SP 800-63B as approving PBKDF2 for password hashing; against it, the security
policy (section 2.7) limits derived keys to storage applications. When AWS or atsec answers, the
assumption becomes `confirmed` or `refuted` with the answer's party, date and reference; a refuted
assumption withdraws every claim that rests on it.

Some things are never assumed. A claim starts only when a certificate's record lists the pinned
source, and the manifest then pins exactly the source that certificate's security policy names.
A host running another operating system gets no claim until a written confirmation is recorded.

### The Path To A Claim

At the recheck of 2026-12-08 no Nervix image may claim the validated module, and
`just fips-module-release` names two reasons for each of the CPU images for linux/amd64 and
linux/arm64 and the CUDA image for linux/amd64:

- No certificate lists a source free of CVE-2026-134056. Certificate #5596 lists AWS-LC FIPS 4.0.0
  at `1276fc7d`, which the advisory affects; the pinned 4.2.0 source at `b67630c7` carries the fix
  and is on no certificate. A certificate that lists a fixed source lifts this reason once the
  manifest pins exactly that source: AWS revalidating a fixed 4.x version, or certifying an AWS-LC 5
  source that carries the fix (the AWS-LC 5 module in NIST's review comes from a snapshot older
  than the fix).
- No image evidence is given. The [FIPS images](#fips-images) enable the FIPS module, and the
  evidence `just fips-image-evidence` records for a built candidate lifts this reason, leaving the
  certificate's.

Each image follows the same path: a certified source, Amazon Linux 2023, a FIPS build that records
its evidence and a recheck before each release. The CUDA image adds its runtime libraries to its
evidence and its host's NVIDIA driver to each deployment's.

## FIPS Release Security Services

A qualifying image needs evidence for the software it ships and the security operations Nervix
controls. The [module claim](#fips-module-claims) identifies the module, its source and its
certificate. A module certificate covers the module itself. The release review establishes how
Nervix uses it. [NIST CMVP FAQ](https://csrc.nist.gov/projects/cryptographic-module-validation-program/faqs)

`tests/fips-services.toml` records the required service outcomes and the customer connector uses
shipped with the image. Each entry names its owner, relevant sources, scope and reason. The
inventory covers native and indirect operations as well as calls through `nervix-crypto`.

An approved outcome may also name a `qualification_blocker`. It records a gap in service
coverage that refuses promotion even when the candidate's observations and evidence pass.
Password sign-in carries none: [Service Coverage For Sign-In](#service-coverage-for-sign-in) maps
credential creation, sign-in, the dummy verification and the padding to the module's PBKDF
service under SP 800-63B-4, and the claim names the `password-verifier` assumption. Operational
password tests and the module's service indicator support that review.

During qualification, trace the source and the locked build graph to the packaged executables,
every server dispatch payload, linked native objects and objects observed at runtime. Exercise
the settings and paths that reach Nervix-owned services. For an approved operation, retain the
service, the parameters and the module's executed service indication where it is exposed. For a
refused mode, retain the typed refusal and exercise the boundary far enough to show that it
stopped the operation before its effect. For a non-security or unreachable operation, retain the
call path or build and configuration evidence that justifies the classification. A checksum
with a documented non-security purpose needs no approved-service indication.

For the ONNX engine, which every server loads at startup whether or not it runs an inferencer,
exercise the CPU provider and the CUDA provider where the image ships it. Observe the native
dependencies the providers load as well as the main model library; the server loads all of them
before it serves, and none afterwards. The FIPS server refuses a configured replacement path before
it opens the library, and so refuses to start. A successful run must still identify the actual
packaged bytes and the provider libraries from the image identified by its digest. Mounted replacements for image files fall outside the reviewed
deployment. See [Detected node properties](node-settings.md#detected-properties).

The official engine also carries its own HTTPS client, a static libcurl with mbedTLS, for its
telemetry uploader. Every server keeps that telemetry off before it starts any thread ([ONNX
Runtime Telemetry](node-settings.md#onnx-runtime-telemetry)), so the uploader never starts and its
cryptography stays unreachable. Retain that evidence from the exercised image: no connection to the
engine's collector and none of the telemetry state the engine writes under the cache directory.

For storage, follow the installed provider through key wrapping, authentication tags, key
derivation and restart. Review any newly reachable seal or open path through node recovery,
ciphertext backup and restore, and any external key service. Check IV generation and uniqueness
per key against the exact module security policy. The deterministic nonce construction currently
in the storage sealer differs from the approved non-TLS encryption path described in section
2.7 of the [AWS-LC 4 security policy](https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5596.pdf#page=20).
When a production caller makes that operation reachable, the release review needs evidence of
an approved service or an exercised refusal before it can take effect.

For offline Azure metadata provisioning, exercise the vault and Microsoft Entra HTTPS
connections from the packaged CLI and record the negotiated TLS parameters. The deployment
qualifies the configured Azure Key Vault service and key for its RSA-OAEP-256 operations.

For offline Vault metadata provisioning, exercise the Vault HTTPS connection from the packaged CLI
and record the negotiated TLS parameters. The deployment qualifies the configured Vault server and
its Transit key for its `aes256-gcm96` operations.

For offline AWS KMS metadata provisioning, the deployment qualifies the configured AWS KMS endpoint
and key, the credential sources the SDK's default chain reaches and the SDK's request signing, as
the `storage-metadata-aws-kms` customer-managed row records; the SDK owns the TLS configuration of
those connections ([Outward TLS Policy](#outward-tls-policy)).

For offline Google Cloud KMS metadata provisioning, exercise the Cloud KMS HTTPS connection from the
packaged CLI and record the negotiated TLS parameters. The deployment qualifies the configured Cloud
KMS service and CryptoKey, whose protection level it chooses, for its `GOOGLE_SYMMETRIC_ENCRYPTION`
operations.

For state inspection continuations, follow a paged `SHOW ... STATE` read through the continuation
key's derivation and its sealing, an opening on another node, and `ROTATE CONTINUATION SECRET`. The
module generates every nonce the continuation sealer uses, through the approved AES-GCM encryption
with internal IV generation, and a node derives the next key before one key's invocations pass
2^32. Retain the service indication for the derivation, the sealing and the opening.

### Customer connector uses

A release reviewer can sign off on the shipped image using its build and library records and
evidence from Nervix's own services. A customer using that image assesses their connector
settings, peers and services. That assessment covers authentication, negotiated TLS and
reconnects, credential providers, request signing and storage encryption. It includes operations
that a connector library performs inside the Nervix process. Both the ordinary and FIPS images
use the connector's documented configuration and its driver's negotiation and error handling.

Rows marked `customer-managed` describe these uses in the source review. A reviewer can map a
shipped native backend to one of these rows with the library's linkage evidence, for example to
record librdkafka and the libcurl it uses for token requests. The shipped binaries' module,
build-graph, linked-library and loaded-library evidence is still required. The customer-managed
rows require no handshake, login, test credential, encrypted table or observed refusal in
`operations.toml`.

The library inventory records the cryptography present in Iceberg and Parquet dependencies. The
Iceberg emitter refuses tables that declare a file encryption key because it writes plain data
files. That rule applies to both builds. Object-store encryption settings are part of the customer
deployment assessment.

### Release evidence

Collect the evidence while building and exercising the candidate. Use one subdirectory per
target named by the module manifest. Use the same `target`, `revision` and `digest` in every TOML
record. The release job supplies the expected candidate revision and image digests independently
of the records.

| File | What to record |
| --- | --- |
| `image.toml` | The existing [module image record](#releases), with every cryptographic server payload and tool |
| `source-review.txt` | The exact revision and reviewed source paths from shipped entry points to the operations, with the settings that reach Nervix-owned services and the shipped code available to customer connector configurations |
| `cargo-build-graph.toml` | One `[[executable]]` per packaged Rust executable or dispatch payload. Give its image `path`, locked `packages` as `name version` strings, its actual `features`, and an `evidence` attachment for the build graph. Keep the target-specific normal and build dependencies from the build, including the native build inputs. |
| `native-linkage.toml` | One `[[object]]` per executable or native object examined. Give its canonical image `path`, file `sha256`, `kind` (`rust-executable`, `native-executable` or `library`), resolved direct dependency paths in `links`, and identified `security_backends`. Attach the ELF and static linkage inspection in `evidence`. |
| `runtime-loads.toml` | One `[[run]]` per exercised `executable` and `configuration`, with an `evidence` attachment and the path and file `sha256` of each mapped object in `[[run.object]]`. Use the running image, including provider registration, to capture loads that do not appear in ELF dependencies. |
| `operations.toml` | Record the `outcome` and `evidence` for each required inventory `id` in `[[operation]]`. Approved entries name the `service`, `indicator` and observed `parameters`. Refused entries name the typed `refusal` and record whether it completed `before_effect`. The source review owns the `customer-managed` entries. |
| `review.toml` | The `reviewer`, `review` link, `reviewed_on` and `expires_on` dates. Record each observed native backend by `name` with its inventoried `operations` and supporting `evidence` in `[[backend]]`. The mapping may reference `customer-managed` entries and still ties every approved operation to the selected AWS-LC module. Record the exact input hashes in `[sha256]` and the SHA-256 of each cited attachment in `[artifacts]`, keyed by its relative path. |

Attach the sanitized build graph, ELF inspection, loaded-image observations and operation
results under `artifacts/` in each candidate directory. An `evidence` reference names one of
those files or `source-review.txt` and can include a section after `#`. Inspect the native
symbols and resolved dependencies on the build artifacts. Use the shipped executables on the
target host for the load and operation observations. AWS-LC's
[service indicator](https://aws.github.io/aws-lc/service_indicator.h.html) pertains to the
invoked service, so record the indication for the operation and its parameters together.

`just fips-service-evidence-hashes <candidate-directory>` prints the hashes of the evidence
records and inventory for the reviewer. `just fips-services-release` checks all targets by
default and requires an independently selected digest for each.

```bash
just fips-services-release "$release_date" "$candidate_revision" "$evidence_dir" \
  --image "cpu-linux-amd64=$cpu_amd64_digest" \
  --image "cpu-linux-arm64=$cpu_arm64_digest" \
  --image "cuda-linux-amd64=$cuda_amd64_digest"
```

The service check compares the normalized reports and the reviewed attachments, including the
file hashes of loaded libraries. Review establishes the reachability and security purpose of a
call path. The check requires that review for the selected image and refuses changed evidence,
missing executables, unaccounted native backends or operations, unapproved service indications,
and expired reviews. A change that adds or changes a security operation updates its inventory
entry in the same PR. The release reviewer rechecks the affected paths on the new candidate and
records a new scope and expiration. Candidate evidence and review artifacts stay with release
qualification.

## Guarantees, Limits And Evidence

The preparation and the FIPS build guarantee:

- Nervix-authored cryptography comes from `nervix-crypto` on AWS-LC: the check refuses any other
  authored use, and the product links exactly one AWS-LC module.
- The FIPS build links AWS-LC's FIPS module alone: the gate refuses a FIPS graph in which another
  crate links AWS-LC or a module crate resolves a second version, and the FIPS image builder refuses
  an executable that links another module or cryptography library.
- A FIPS server binds no listener and opens no store until its module has reported approved mode,
  passed its integrity test and self-tests and reported the version string the manifest pins.
- Every security digest, security random value, password credential and signature authored by
  Nervix comes from AWS-LC through the boundary. Each non-approved hash authored by Nervix has a
  recorded non-security purpose.
- The interconnect speaks only TLS 1.3 with mutual certificate authentication and the fixed
  approved set, which every client and server bundle checks when it is built.
- A node adopts interconnect credentials only after its own certificate verifies, against the
  bundle's own anchors, for both TLS roles and by the bundle's clock, exactly as its peers verify
  it.
- Outward TLS on the governed paths follows the committed resolved policy: validated as a pair
  before commit, installed on every node without a restart, captured once by each new connection,
  and never changing a connection already open.
- A random fill is complete, or the process aborts: there is no partial, default or deterministic
  production substitute.
- Passwords are never stored. Known, unknown and invalid user names perform the same iteration
  work, and a user created at a smaller cost is padded to the largest admitted cost. Every
  password calculation stays inside the module's approval conditions, and a FIPS build refuses
  one its module does not approve.
- The private-key owners Nervix holds clear their material when dropped and never print it, and a
  cluster signer signs without exporting its key.
- A sealer never repeats a nonce under its key, a random-nonce sealer seals only with nonces the
  module generates, and both refuse an invocation or plaintext beyond the SP 800-38D limits; a key
  wrap, an AES-GCM opening and an HMAC verification refuse every altered bit they cover.
- The continuation secret lives only in the consensus store and memory: no `DESCRIBE`, log line,
  metric, settings report or archive carries it, and its record shows only its generation.
- No storage key, derived key or metadata secret is persisted: each comes from the operator's key
  document whenever a node reads it ([Storage Keys](storage-keys.md#what-is-never-stored)).

Its limits:

- The ordinary build links the ordinary AWS-LC module. Approved algorithms and selected suites
  establish no validated module, deployment or certificate.
- The policy does not govern the driver-owned TLS configurations listed under [Outward TLS
  Policy](#outward-tls-policy), nor signature schemes. Rustls's process default stays AWS-LC's
  default provider for SDKs that build their own configurations.
- Some shipped libraries [implement security cryptography outside AWS-LC](#inventory-outside-aws-lc).
  Customers assess the operations those libraries perform in their connector deployments.
- AWS-LC marks its Ed25519 signing, which NATS authentication uses, unsuitable for FIPS.
- A non-security checksum is no seal: whoever can replace the data and its checksum together can
  construct a self-consistent input.
- The check reads syntax. It resolves no type, trait or cross-file re-export, and review, not the
  parser, establishes that a recorded purpose is true.
- Native libraries built from source are outside the count, which reads crate names; this chapter
  lists their cryptography.
- No certificate lists the module source the FIPS builds pin, and a claim for the crate's build
  rests on an assumption AWS or atsec has not confirmed ([FIPS Module Claims](#fips-module-claims)).
  The FIPS images are candidates until release qualification. The release check reads recorded
  evidence: it does not inspect an image or a host itself.
- The FIPS build compiles `aws-lc-sys` without linking it, since Cargo's features are additive. The
  gate holds which crates could link it, and the image inspection shows that none does. A FIPS
  image's SBOM still lists it, since `cargo auditable` records Cargo's resolved graph.
- The image inspection reads each executable's symbols and dynamic section. It sees no library a
  process loads at run time, such as ONNX Runtime and its execution providers; [FIPS Release
  Security Services](#fips-release-security-services) records those loads.

Its evidence:

| Claim | Evidence |
| --- | --- |
| The boundary's digests, randomness, providers, signing and module status | `just test-crypto`, including the interconnect provider's exact approved members and order; `just test-signature-vectors` with the NIST CAVP P-256 vectors, the RSA-2048 SPKI/RS256 vector and the cross-build vectors both builds verify, and `just test-signature-vectors fips` on the FIPS module; the registered `crypto-*` properties (including `crypto-rsa-pkcs8-malformed` and `crypto-rsa-spki-rs256-claims`) through `just test-crypto-properties` |
| AES-256-GCM, key wrapping, HMAC-SHA-256 and SP 800-108 derivation | `just test-crypto symmetric`: GCM test cases 13 to 16 of McGrew and Viega, RFC 3394 section 4.6, RFC 4231 cases 1 and 2, and NIST ACVP KDF-1.0 counter-mode HMAC-SHA2-256 cases 1283 and 1291, which a random-nonce sealer's opening also reads; the `crypto-aes256-gcm`, `crypto-aes256-gcm-random-nonce`, `crypto-aes256-key-wrap` and `crypto-kbkdf-hmac` properties |
| Sealed state inspection continuations | The continuation codec's owner tests, the `state-inspection-sealed-continuation` and `state-inspection-sealed-continuation-malformed` properties, the Shuttle check of a rotation while tokens are sealed and opened, and `tests/features/runtime/state_inspection_continuations.feature` on one and three nodes, which also finds the secret in no command output, metric or backup archive |
| The storage key provider | `just test-storage-keys`, the `storage-keys-*` properties, the Shuttle check `just test-shuttle-package nervix-storage-keys` runs, and `tests/features/cluster/storage_keys.feature` on one and three nodes |
| The offline metadata commands | The provisioning owner tests, the AWS KMS authority's conformance run against the AWS KMS emulator, the `storage-keys-wrapped-metadata*`, `storage-keys-providers-config*`, `storage-keys-association-encoding` and `storage-keys-aws-kms-*` properties, and `tests/features/tools/storage_keys_metadata.feature` for the local and AWS KMS kinds, which also finds no AWS credential in any output |
| The algorithm catalog, aliases and typed selections | `just test-crypto-policy` and the `tls-algorithm-selections` and `tls-algorithm-unknown-names` properties |
| Outward policy publication and capture | `just test-tls-policy` and the production-owner Shuttle check `just test-outward-tls-publication` runs ([Data-Plane Concurrency](data-plane-concurrency.md#outward-tls-snapshot-capture)) |
| Public behavior | `just test-outward-tls-policy`, the outward TLS policy scenarios on one and three nodes; `just test-crypto-scenarios`, the hashing, authentication and internal TLS scenarios; `tests/features/cluster/password_credentials.feature` |
| Interconnect credential validation | The ordinary build's owner tests, `just test-interconnect local_credentials`, and the FIPS build's, `just test-interconnect-openssl`. The Turmoil checks `local_credentials_follow_the_simulated_certificate_clock` and `a_refused_replacement_leaves_peers_authenticating_the_working_credentials` in `just test-turmoil`. The startup, replacement and chain-shape scenarios of `tests/features/cluster/internal_tls.feature` on one and three nodes, through `just test-interconnect-scenarios` and `just test-interconnect-scenarios fips` |
| FIPS interconnect authentication | `just test-signature-vectors fips` for the fixed provider, `just test-interconnect-scenarios fips` for one- and three-node admission and credential rotation, and `just test-interconnect-openssl` for independent TLS peers, intermediate certificates and certificate purposes. The OpenSSL check requires version 3.5 or later. See [FIPS interconnect credentials](interconnect.md#fips-interconnect-credentials) for provisioning and preflight. |
| Kafka sign-in on the product's AWS-LC | `just test-kafka-sign-in`, and `just test-kafka-sign-in fips` on the FIPS module: a Kafka ingestor and emitter read and write over librdkafka's TLS with a certificate authority alone, with a SCRAM-SHA-512 password, and with an OAUTHBEARER token librdkafka fetches over HTTPS through libcurl, on one and three nodes; a wrong password, a client secret the token endpoint refuses and a token issued for another audience each report an authentication failure and deliver nothing |
| Password credentials | the `password-credentials` and `password-credentials-malformed` properties |
| Password sign-in on both AWS-LC builds | `just test-password-scenarios` and `just test-password-scenarios fips`: credential creation, the password profile's refusals, sign-in through every listener, equal work, and restart and restore on one and three nodes. `just test-signature-vectors` and `just test-signature-vectors fips` run the boundary's PBKDF2 vectors at the profile's bounds, and on the FIPS module they also check its service indicator at each approval bound and below it. |
| Real-process recovery | the three-node `leader-crash` chaos scenario's outward TLS observations, which `verify-outward-tls-evidence.sh` judges and `just test-chaos-outward-tls` self-tests ([External Cluster Chaos](cluster-chaos.md#crash-scenarios)) |
| The check, the count and the gate | `just ratchet` in `just validate`, the `tools/nervix-lint` tests and the `typed-non-aws-lc-crypto` and `typed-gate-product-graph` properties |
| The FIPS build's one module | `just ratchet`'s FIPS-build rule; inside the FIPS image builder, the inspection of the server's loader and every dispatch payload, the CLI and the formatter, which refuses the image; `just fips-image-inspect` on a built image, which refuses a build that enables only the boundary's `fips` feature; the inspection, build-record and evidence fixtures of `scripts/tests/test_fips_module.py` |
| Startup verification of the module | `just test-signature-vectors fips`, whose provider tests check the module's approved mode, integrity test, self-tests and version on the FIPS module and its report on both builds; `just validate-fips-module`, which holds `provider::FIPS_MODULE_VERSION` equal to the manifest; the `crypto-module` report of every executable in the image evidence |
| The FIPS module manifest and the claims it decides | `just validate-fips-module` in `just validate` and CI's checks: the manifest against `Cargo.lock`, the crate's bundled commit and each target's Dockerfile stage, and the positive and negative manifest, image and host fixtures of `scripts/tests/test_fips_module.py`; `just fips-module-release` and `just fips-module-deployment` |
| FIPS security-service evidence | `just validate-fips-module` runs the inventory check and the positive and negative artifact fixtures of `scripts/tests/test_fips_services.py`. Run `just fips-services-release` against the reviewed artifacts of the exact release candidate. |

These are algorithm, representation and behavior checks. None of them qualifies a FIPS build; the
migration's qualification runs them on the FIPS module.

The FIPS forms of the Kafka, password and interconnect scenario recipes require the packaged ONNX
Runtime in the test environment. [FIPS Authentication Scenarios](developing-nervix.md#fips-authentication-scenarios)
describes the required library and how to run the tests.
