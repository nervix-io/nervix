# Shared Licensing Protocol

`nervix-licensing-protocol` owns the signed contract shared by Nervix, the licensing service and
the test service. It is an engine: callers provide typed state, UTC instants and explicit work
bounds. It reads no clock, performs no I/O, and knows no graph, consensus or database type.
The service consumes this crate and `nervix-crypto` at a pinned Nervix git revision; it does not
copy their types or verification rules.

This chapter owns the shared representations, signature profile, trust derivation, condition
resolution and decision validation. [Cryptography](./cryptography.md) owns the AWS-LC boundary.
The cluster coordinator, persistence and enforcement integrations consume these outcomes at their
own boundaries; a verified signature alone never authorizes a graph operation.

## Documents And Bounds

The current payloads include decisions, operation-specific activation requests, stream tickets,
key-possession proofs, working-key authorizations, revocations, root successions, root custodians'
proofs of life, the decision and trust-bundle response envelopes, challenge exchanges and the
closed problem-details catalog. Fixed structures reject unknown fields;
timestamps use RFC 3339 `DateTime<Utc>`. Requests have one exact flat shape per operation. Create
and adoption refresh omit committed state; the three committed revision/time fields are present
together for an established refresh, release, rotation or stream ticket. Secret strings zeroize
on drop and redact `Debug`; transport and persistence owners also protect serialized copies.

`DocumentLimits` carries nonzero byte, signature-count and trust-document bounds from the caller.
Nervix admits a 96 KiB licensing envelope, enough to carry a full three-root succession,
authorization and revocation with their public root sets. The HTTPS fixture uses the same limit.
The receiver checks the complete trust inventory's signed bytes before retaining copies or
preparing root keys. An identical trust document supplied again in a response uses the stored copy.
Compact input is bounded before framing allocations. The signer first serializes the typed payload
with a bounded writer and checks the resulting compact document against the caller's limit.
The HTTP owner bounds the response body before deserializing it.

## Signature Profile

Compact JWS follows [RFC 9964](https://www.rfc-editor.org/rfc/rfc9964.html) with pure ML-DSA-65
and an empty context. A signature is exactly 3,309 bytes, encoded as 4,412 unpadded base64url
characters. The protected header contains exactly `alg: ML-DSA-65`, `kid` and `typ`. An extra
member with a null value is refused. Public JWKs contain only `kty: AKP`, `alg: ML-DSA-65` and
`pub`, the canonical unpadded base64url encoding of the 1,952-byte public key. The key identifier
is the RFC 7638 SHA-256 thumbprint over the RFC 9964 projection of `alg`, `kty` and `pub`.

| Payload | Protected `typ` |
| --- | --- |
| Decision | `nervix.licensing.decision` |
| Activation request or key-possession proof | `nervix.licensing.request` |
| Stream ticket | `nervix.licensing.stream-ticket` |
| Working-key authorization | `nervix.licensing.trust.working-key` |
| Working-key revocation | `nervix.licensing.trust.revocation` |
| Root succession | `nervix.licensing.trust.succession` |
| Root custodian's proof of life | `nervix.licensing.trust.proof-of-life` |

The maintained `jsonwebtoken` decoder exposes the original protected JSON so the engine can
enforce the exact header. Its AWS-LC backend verifies the original compact signing input. The
engine then decodes the typed document from those payload bytes. A payload of the wrong shape
and an invalid signature have distinct refusals. Licensing applies its own typed time and
audience rules using the caller's clock. Reformatting equal JSON invalidates a signature.

A received request verifies under the key it must be signed by. An established refresh, release,
rotation or stream ticket verifies under the cluster key its activation is bound to. An
`activation.create` request is self-signed: its payload carries the cluster key, which is the one
payload member read before the signature verifies, and only to be the key that must verify it. The
protected `kid` must be that key's thumbprint and the signature must verify under it over the
received bytes before the request is decoded, and only a creation carries its signer. A refusal
names the envelope, the signer, the signature or the payload.

A signature set contains compact members with exactly equal payload segments and distinct key
identifiers. Canonical unpadded base64url makes decoded-payload byte equality equivalent to segment
equality. A root threshold counts only distinct verified keys in that epoch, never the number of
members supplied. Invalid or unknown signatures cannot contribute to it.

The offline ceremony can prepare the exact JWS signing input for a root kept in an external
custodian account. `ExternalSigningInput::prepare` serializes the typed document and its
ML-DSA-65 protected header under the same size bound as an ordinary signature. The custodian signs
those bytes with pure ML-DSA-65 and an empty context. `complete` accepts the raw 3,309-byte
signature and verifies the resulting compact JWS against the prepared document and public root
before it can join a signature set. The private root does not
enter the licensing service or the ceremony operator's workspace. A changed payload, another
root or a malformed signature fails verification.

## Trust And Provisioning

An embedded epoch is trusted. A verified threshold succession can add exactly the next epoch;
input order does not replace the chain. Working-key authorization requires a trusted epoch,
content-matching key identifier, supported protocol, ordered validity window and the decision use.
The window is inclusive and evaluated at the signed decision's `issued_at`.

Revocation is an independent forward-looking check. Applying a new decision refuses a revoked
signing key. Reload verifies the committed signature and authorization, preserves the decision,
and reports `signing_key_revoked`; `revoked_at` is informational. Trust state retains the original
accepted signed documents so its owner can store and reverify them, together with the embedded
bundle. A conflicting serial or root epoch fails closed; serials are compared from what each
document verified to, without verifying it again.

The verified state reports what each supplied document states, in supplied order, with its exact
signed form: an authorization's key, use, window, serial and root epoch, a revocation's key and
serial, a succession's epochs and roots. It answers which authorization of a key covers an instant,
whether a key is revoked and which root sets are trusted. For a holder that lists the working keys,
revocation serials and succession serials it stores, it selects the documents that holder lacks to
verify a decision a given key signed: that key's authorizations when the holder holds none of
them, and every revocation and succession it does not hold, the build's own embedded successions
first. Its publication is the trust bundle a service serves: the trusted root sets by epoch and
every verified succession, authorization and revocation in its signed form. Only those signed
members are authoritative; a receiver verifies them against its own embedded bundle and never
learns an anchor from the published root sets.

A proof of life is a root custodian's dated statement that the custodian still holds a root key,
so that a lost key is discovered before a ceremony needs it. One root signs it alone, under its own
`typ`, and it names that root and an epoch. It verifies when its signature checks under a root of a
trusted epoch, it names the root that signed it, and the epoch it names is trusted and holds that
root; a root a succession carries into the next epoch may name either. It reaches no threshold,
grants nothing and is no trust document: a trust state refuses to build from one, and the trust
documents a holder stores never include it. A proof of life whose signature profile or payload
does not verify is refused as a proof of life, never as a trust document.

Every production build embeds the production root ceremony's reviewed output,
`production_trust_bundle.json`, verbatim as `PRODUCTION_TRUST_BUNDLE`, so it compares byte for byte
with the ceremony record. It holds root epoch 0, three ML-DSA-65 roots with a threshold of two, and no
successions. `EmbeddedTrustBundle::production()` is its typed form, parsed once per process on first
use and shared by every licensing environment. A later epoch reaches a build either through a
threshold succession the service publishes or as an embedded succession a new ceremony adds to the
file. This crate exposes no runtime configuration that replaces the server's anchors. Test-service
roots are explicit engine inputs; their availability in a server belongs to its separate
testing-only composition seam.

## Conditions And Resolution

`nervix-licensing-vocabulary` owns the runtime-independent `Quota` value and its arithmetic.
The protocol re-exports that one type. Vocabulary consumers can use its bounded/unlimited
distinction without depending on cryptography.

The catalog declares the kind, scope and owner of every current name. Cluster quotas and
capabilities belong in `usage`; relationship quotas, durations, sets and policy belong in
`operating`. Licensing never limits base features such as nodes or domains, so the catalog declares
no cluster quota: a capability's own limit is the only cluster quota a later catalog may declare.

| Name | Kind and scope | Owner |
| --- | --- | --- |
| `licensing.dummy` | capability, cluster; removing it affects no existing use | none: it changes nothing |
| `storage.encryption` | capability, cluster; removing it affects existing use | storage encryption, through the published licensing policy's verdict; no state owner reads it yet |
| `storage.encryption.vault` | capability, cluster; removing it affects existing use | storage encryption with HashiCorp Vault keys, through the policy's storage encryption verdict beside `storage.encryption`; no state owner reads it yet |
| `storage.encryption.aws_kms` | capability, cluster; removing it affects existing use | storage encryption with AWS KMS keys, through the policy's storage encryption verdict beside `storage.encryption`; no state owner reads it yet |
| `storage.encryption.google_kms` | capability, cluster; removing it affects existing use | storage encryption with Google Cloud KMS keys, through the policy's storage encryption verdict beside `storage.encryption`; no state owner reads it yet |
| `storage.encryption.azure_key_vault` | capability, cluster; removing it affects existing use | storage encryption with Azure Key Vault keys, through the policy's storage encryption verdict beside `storage.encryption`; no state owner reads it yet |
| `audit.log` | capability, cluster; removing it affects existing use | audit logging collection and direct administrative reads of retained history, through the published licensing policy's audit log verdict; no audit owner reads it yet |
| `audit.log.streaming` | capability, cluster; removing it affects existing use | audit log streaming to external destinations, through the policy's audit log verdict beside `audit.log`; no audit owner reads it yet |
| `license.activations.persistent` | quota, license | service activation capacity |
| `license.activations.ephemeral` | quota, license | service activation capacity |
| `activation.kinds` | persistent/ephemeral set, organization | service activation admission |
| `ephemeral.max_lifetime` | bounded duration, organization | activation creation |
| `refresh.interval` | bounded duration, organization | decision timing |
| `refresh.overdue_after` | bounded duration, organization | decision timing |
| `offline.allowance` | bounded/unbounded duration, organization | decision timing |
| `offline.on_lapse` | closed `freeze` policy, organization | cluster capability freeze |
| `transition.capability_removal_grace` | bounded duration, organization | transition arithmetic |
| `transition.quota_reduction_grace` | bounded duration, organization | transition arithmetic |

A capability is `enabled` or `disabled`, and a capability a document does not list is disabled.
Its catalog entry also declares whether removing it affects existing use, as a quota's entry
declares whether a reduction affects existing usage; that decides whether its removal starts a
transition. Nothing in Nervix reads `licensing.dummy`: a license enables it so that
`DESCRIBE LICENSE` shows that a verified decision reached the cluster, and since nothing uses it,
removing it starts no transition. `storage.encryption` permits Nervix to protect the state it
stores and to read protected state back; no storage owner reads it yet. Its four external key
provider add-ons, `storage.encryption.vault`, `storage.encryption.aws_kms`,
`storage.encryption.google_kms` and `storage.encryption.azure_key_vault`, each permit it to keep
wrapping keys in that provider. `audit.log` permits collecting audit events and reading retained
audit history directly, and `audit.log.streaming` permits external audit delivery beside
`audit.log`; no audit owner reads either yet. All seven are independent capabilities in the signed
document: a plan enables any subset of them, and the free policy disables all of them like every
other capability. The use of none of these seven is measured: each counts as in use whenever it is
enabled, so every removal of an enabled one keeps it permitted for the capability removal grace. A
decision that removes several of them at once records one transition that keeps them all, with one
deadline; each removal keeps its own deadline, which a later removal of another capability never
moves. A bounded quota of zero, an unlimited quota, and an absent override are
distinct. Plans provide every catalog name except capabilities; overrides replace
complete values for only the names they contain. The service refuses unknown names. A receiving
cluster retains an unknown name's complete external JSON and ignores it during evaluation; a known
name with an invalid value is always refused. This extension behavior is part of the external
contract.

Capabilities keep a cluster and a service built from different catalogs compatible in both
directions. A service that does not know a capability yet signs decisions without it, and a
cluster that knows it treats it as disabled. A cluster that does not know a capability ignores it
and counts it among the conditions it did not understand. Every other kind of condition stays
required: a cluster refuses a decision that lacks a quota, duration, set or policy it knows, so the
service learns such a condition before a cluster that knows it activates against that service.

Resolution validates the complete plan and partial overrides, applies overrides, derives status
from the supplied organization/license/activation facts and instant, and hashes the complete result using
SHA-256 over typed serialization with fixed field order and sorted maps. Active usage is resolved
from the assignment. Every non-active status uses the free usage policy, except expired ephemeral
activations, whose usage is empty. Operating conditions remain authoritative in each state.
An organization suspension yields suspended/free usage even when the license itself is active.
The free policy disables every capability, leaves every cluster quota the catalog declares
unlimited and has no operating half. A cluster applies its own embedded free policy for every
non-active status and accepts a non-active decision whatever usage it carries, so a cluster and a
service built with different free policies stay compatible.
An expired lifetime is a firm stop even if the license or activation also has another terminal state.

## Decision Acceptance

The verifier returns a private verified outcome. Validation then checks these rules against typed
caller inputs and returns `DecisionRejection` on failure:

1. The exact envelope, signature, authorization and apply/reload revocation rules above hold. A
   decision whose signature profile or payload does not verify is refused as a decision, never as
   a trust document.
2. The document kind and protocol match this build.
3. The service equals the caller's compiled deployment address.
4. Activation, cluster, kind, creation, expiry, request and key identity match the committed binding.
   A pending key with checked generation `+1` is accepted only for completing that rotation.
5. Decision revision, conditions revision and issue time cannot move backwards. An equal decision
   revision is a no-op only for the identical logical decision; equal conditions revisions cannot
   label different conditions.
6. `refresh_after <= overdue_at <= valid_until` when bounded; ordinary decisions also require
   `issued_at <= refresh_after`. A rotation can be issued after its preserved refresh deadline;
   its typed completion context checks the next key generation, and consensus requires the signed
   timing to equal the committed timing. The stored decision retains that acceptance context for
   recovery verification. Term and ephemeral timing remain internally consistent.
7. Status and known conditions are valid, and every known condition other than a capability is
   present. Acknowledged transitions have unique identities,
   known revisions, a deadline at or after their start and at least one affected entry, all of one
   kind and each naming its condition once: cluster quotas whose reduction affects existing usage,
   each reduced below its usage, or capabilities whose removal affects existing use.

Validation mutates nothing. Its owner keeps committed state on rejection and decides how to report
or retry. A request's logical idempotency digest excludes exactly `challenge` and `sent_at` and
includes every other field. It recursively sorts JSON object keys even when another dependency
enables serde_json's insertion-order feature, so service and product builds agree.

## Impact And Grace

`EffectiveUsage` carries the committed target and existing transitions. Impact assessment compares
the target with actual usage and the current effective allowance. Improvements and reductions that
already fit usage create no grant. An affected quota gets only the newly affected amount below the
previous target; earlier amounts retain their deadlines. A capability is affected when the
conditions in force enable it, the target disables it or leaves it out, and its catalog entry
declares that removing it affects existing use. A capability already disabled in the conditions in
force, such as one still under an earlier removal's grace, is not affected again, so that grace
keeps its deadline.

One transition covers conditions of one kind, so it has one grace and one checked deadline: the
quota entries of one change share a transition whose deadline follows
`transition.quota_reduction_grace`, and the removed capabilities share another whose deadline
follows `transition.capability_removal_grace`. Both record the same start and the same explicit
decision, tick or release trigger. A transition's `affected` list holds entries of its one kind: a
quota entry carries the condition, the previous and target quota and the usage at the start; a
capability entry carries only the condition, because a removed capability was enabled and its
target is disabled. A list that mixes the two is refused. Expiry creates no transition.

For example, reducing an unlimited cluster quota to four while seven units are in use protects
three units. A later
reduction from four to three protects one further unit, keeping the first deadline. The effective
allowance is seven until the first deadline, four until the second, then three. An improvement caps
remaining grants at their protected existing usage, preventing expansion. A capability the target
enables again ends its grant at once. Same-revision refreshes create no transition. A term-end tick and a release assess their actual policy change even when
there is no newly issued conditions revision; neither invents a signed revision to select that
behavior. The committed trigger and its complete inputs determine the result. A deterministic
UUIDv8 derives from the complete replicated impact inputs;
the engine reads neither randomness nor a clock. The caller owns retaining, acknowledging and
removing transitions, and feature owners decide what an over-limit state permits.

## Evidence

Focused tests cover positive and negative trust/decision rules, request signers, verified trust
facts, lacking-document selection and publication, original-byte signature checks, strict fixed
structures, operation shapes and checked grant arithmetic. Six registered bounded properties cover
complete representations, resolution, malformed JWS and self-signed requests, trust chains, impact
and request digests; their budgets and corpora are in the [property register](./property-testing-and-fuzzing.md).
The cryptographic boundary retains the NIST and cross-build P-256 vectors.

The cross-build signature vectors of licensing specification §17.6 hold, for every document type,
one compact JWS that the ordinary AWS-LC build signed and one that the FIPS build signed. Both
cover the same fixed documents, signed with public test-only keys. Every build verifies both sets
the way a receiver does. The succession, authorization and revocation verify through the chain
from an embedded root. The successor root verifies the proof of life. The authorized working key
verifies the decision. The carried cluster key verifies the creation request, and the bound
cluster key verifies refresh, release, rotation and the stream ticket. The pending cluster key
verifies the possession proof carried by the rotation.
Each check compares the decoded document and refuses the vector with one signature byte changed.
Nervix CI runs them on the ordinary module, so it verifies what the FIPS module signed; the
licensing service's FIPS lane runs them on the FIPS module at the Nervix revision the service pins,
so it verifies what the ordinary module signed. AWS-LC's ML-DSA signatures are randomized, so each
build's vectors are produced once and committed: `just signature-vectors ordinary` and
`just signature-vectors fips` rewrite one build's set, the FIPS one needing Go and CMake, and a
change to a signed document's shape rewrites both together. `just test-signature-vectors` runs this
crate's and the boundary's tests, both builds' vectors included, on either build.

These checks do not claim a FIPS-qualified deployment. The shared engine has no product endpoint
or concurrent state machine, so Cucumber and concurrency-model execution belong to its later
integration owners.

## Production Smoke Test

`tests/features/licensing/production_smoke.feature` checks that a Nervix cluster accepts a license
from the production licensing service, `licensing.nervix.io`, as a customer's cluster does. No step
starts the in-repo test service, so one- and three-node clusters use the compiled production address
and trust bundle. Each cluster activates the production smoke-test account's license as ephemeral,
shows `capability licensing.dummy: enabled` in `DESCRIBE LICENSE`, refreshes its decision,
rotates the cluster signing key, refreshes under that key, and releases the license. The
post-rotation inspection must still show a verified decision and the test capability.

The account's plan grants nothing beyond the free policy except `licensing.dummy`, which changes
nothing, so a leaked key is worth nothing. Its plan allows only ephemeral activations, four at a
time, each for at most an hour, so a run that never releases frees its slots by itself.

`just test-licensing-production-smoke` runs the scenarios. It needs the account's license key in
`NERVIX_LICENSING_SMOKE_KEY`, which no step writes to the scenario text, its output or its logs.
Ordinary scenario runs exclude the scenarios by their `@production_licensing` tag. In CI, the
Licensing Smoke workflow runs them nightly on `main`, on demand, and for a pull request labeled
`licensing-smoke`, with the key from the repository secret of the same name. Never on every pull
request: a fork's pull request receives no secrets, and an outage of the production service must
not block unrelated work.

## Notification Payloads

`notifications` owns the current typed `sync`, `decision` and `trust` payloads and their JSON
mapping. Every payload carries its notification revision. Sync also carries decision, conditions
and maximum trust-document serial; decision carries its decision revision and reason; trust
carries its trust serial. The SSE event name selects its exact payload, and the transport checks
that the numeric event identifier equals that payload's notification revision. Missing, unknown
or incorrectly typed fields are refused. HTTP/SSE framing belongs to maintained transport code.
These values are invalidation hints only: no field carries a permission or bypasses signed-decision
verification. The existing `licensing-protocol-json-roundtrip` property covers all three complete
current values, Unicode reasons and canonical JSON, with its documented domain version.
