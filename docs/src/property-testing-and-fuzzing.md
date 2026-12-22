# Property Testing And Fuzzing

The temporary CI execution policy disables every fuzz target, regardless of labels, schedules,
manual dispatch or reruns. Re-enabling it requires an explicit user decision. Local targeted
campaigns remain available when a concrete risk needs them; they are not routine replacements
for broad CI qualification. The sanitizer job configuration and its budgets below are retained
while execution is disabled. Ordinary corpus tests, permitted randomized checks, report integrity
and the complexity gate retain their own verdicts.

Bolero is Nervix's default property-test engine for representation correctness. Each property is
an ordinary Rust test beside its production owner and a registered custom libFuzzer target. The
generator, production path and assertion are the same in both modes.
`tests/bolero-targets.toml` is the single inventory. Its IDs remain stable while a
generator-domain version advances when the current representable shape changes.
The register below records each target's owner, invariant, generated domain version and bounds.
The invariant describes the equality or reference oracle; the domain names the values or operation
sequences under test. Where a representation coverage map owns more detailed value families, a
target addition or change updates that map and the register with the inventory in the same change.

Explicit emitter destination properties cover logical key presence, empty values, STRING/BYTES
encoding and source-ordinal modulo routing through their production owners.
`pulsar-record-destinations` draws at most 64 key scalars or raw bytes, a full-width source ordinal and
one to 256 SDK producers (domain v1, 128 iterations, 128 input bytes).
`kafka-destination-partitions` draws a full-width source ordinal and one to 65,536 native
partitions (domain v1, 128 iterations, 32 input bytes); deterministic edges also cover
`i32::MAX` partitions. Both retain zero and boundary corpus seeds.

## Property Contract

A lossless encode/decode or representation conversion asserts equality with the complete original
value over bounded, valid current inputs. Equality includes every significant field and order,
branch and domain identity, nullability, type and sensitivity. Where `PartialEq` is not
the contract, the property uses an explicit complete oracle. Float bit patterns and Arrow schema,
logical values and validity are examples; physical buffer layout need not match when it is not
public semantics. Canonicalizing, lossy and one-way transformations state and test their actual
contract. Malformed input has separate rejection and boundedness targets, so a round-trip
generator cannot pass by producing mostly invalid values. Reference models, operation sequences,
scalar/SIMD differential checks, encoded-size bounds and segmentation invariance are other useful
Bolero properties.

Generators stay in test code, construct bounded valid values, cover supported variants and
deliberate boundaries, and never reintroduce historical shapes. They may not add test-only product
APIs, row carriers, persistence for volatile state, or inner-layer parser dependencies. A Bolero
property is independent of live services. Public behavior, concurrency and recovery retain their
own Cucumber, Shuttle, Loom, Turmoil and external Chaos evidence.

Compile-time API restrictions use paired Rustdoc examples beside the owning API: a `compile_fail`
example for the forbidden call and a compiling example with the current imports and supported
signature. `just test` invokes `just test-capability-docs` for the capability owners;
`just test-primitives-compile` exercises primitive doctests in their declared execution modes.
CI runs the first for a pull request labeled `extra-doctests` and the second for one labeled
`extra-primitives`. An import
that no longer resolves cannot serve as evidence of the intended restriction. Nervix uses no
`trybuild` dependency, harness, fixture source or diagnostic snapshot for these checks. Doctests
prove only the build configuration in which they run; Cargo graph and target probes, compiler
fixtures, public scenarios and concurrency models keep their separate contracts in
[Execution Primitives](./execution-primitives.md#verification-contracts).

These product API checks keep independent verdicts outside native coverage totals. The compiler
rules' paired fixture doctests are different: they run inside the instrumented source-contract
producer, with product API doctests finishing separately. Compiler-cache and Deloxide supervision
qualification also stay outside collection; the [coverage evidence boundary](./coverage-reports.md#verification-outside-collected-counters)
records their scope without treating a passing qualification as a completed campaign or model.

## Target And Representation Register

The Rust runner, gate, audit and diagnostic-owner applicability check consume the same typed
compiler evidence. The runner properties below own its persisted representations; readers add
deterministic checks of their projections without introducing a second report shape or decoder.

| ID | Package and invariant | Domain | Ordinary cases | Input limit |
| --- | --- | --- | ---: | ---: |
| `vm-list-arithmetic` | `nervix-vm` complete result shape, validity, float bits and first typed message error against independent scalar arithmetic at every integer and float width | fixed/ragged and mixed lists, nested fixed arrays, empty/null/sliced rows, shared and per-row scalars, v2 | 128 | 512 bytes |
| `backup-partition-topology` | `nervix-backup` complete captured inherited control state through primitive record framing and validation | pending and active sources, automatic and grouped layouts, source and partition epochs, suspended producers, retained units and installed intake counts, v3 | 128 | 512 bytes |
| `tls-algorithm-selections` | `nervix-crypto-policy` complete member and order equality through canonical names, JSON and rkyv | bounded current selections, including complete catalogs and approved defaults, v2 | 256 | 64 bytes |
| `tls-algorithm-unknown-names` | `nervix-crypto-policy` exact typed kind and offending-name refusal without a panic | bounded unknown names with Unicode and binary-derived text, v1 | 256 | 64 bytes |
| `licensing-protocol-json-roundtrip` | `nervix-licensing-protocol` Every current notification, signed decision status, operation, stream ticket, trust document, proof of life, decision and trust-bundle response, quota and capability transition, ML-DSA-65 public key, condition and problem detail preserves the complete typed value and canonical payload bytes, including Unicode, optional fields and unknown external values. | bounded current values and boundary/Unicode inputs, v8 | 128 | 256 bytes |
| `licensing-conditions-resolution` | `nervix-licensing-protocol` Complete valid plans and partial overrides resolve to the independent complete expected conditions, preserve every field, and have insertion-order-independent SHA-256 digests. | bounded current values and boundary/Unicode inputs, v4 | 128 | 256 bytes |
| `licensing-jws-malformed` | `nervix-licensing-protocol` Bounded arbitrary framing refuses decisions and self-signed requests without a panic. Malformed public keys and different algorithms are refused. Each selected ML-DSA-65 signature-byte change, shortening, and self-signed request payload mutation is refused. The unchanged originals verify to the complete decision and request. | bounded current values and boundary/Unicode inputs, v4 | 128 | 256 bytes |
| `licensing-trust-chain` | `nervix-licensing-protocol` Distinct threshold signatures authorize the working key with complete trust-document round trips; insufficient and repeated signers never grant trust, revocation refuses apply while reload retains verified state, and the verified state reports exactly the signed payloads, the documents a holder lacks and its complete publication. | bounded current values and boundary/Unicode inputs, v2 | 128 | 256 bytes |
| `licensing-impact-assessment` | `nervix-licensing-protocol` Decision changes and same-revision Tick/Release reductions grant exactly the newly affected amount with a deterministic identity and deadline, preserves complete transition records, and removes the allowance exactly at that deadline; under the same triggers, for every combination of the states the conditions in force and the target give `storage.encryption` and its four external key providers, exactly the ones the conditions in force enable and the target disables are removed, together in one transition that lists them in catalog order with the capability removal grace. | bounded current values, Decision/Tick/Release triggers and every before/after state of the five storage capabilities, v5 | 128 | 256 bytes |
| `licensing-request-digest` | `nervix-licensing-protocol` Every current request operation and stream ticket keeps the same complete logical digest across challenge/timestamp refreshes, while each tested meaningful field mutation changes identity. | bounded current values and boundary/Unicode inputs, v1 | 128 | 256 bytes |
| `licensing-storage-encryption-verdict` | `nervix-server` For every state `storage.encryption` and each external key provider can be in (enabled, disabled or permitted until a grace deadline) and every read, write and update over local and external key providers, the storage encryption verdict equals the independent oracle over `storage.encryption` and each distinct provider the use names: disabled when one is, permitted until the earliest deadline when one is under a grace, enabled otherwise; a provider named twice and the order of a use's providers change nothing. | every capability state with bounded deadlines and every read, write and update over the five kinds of key provider, v1 | 128 | 64 bytes |
| `benchmark-metrics-report` | `nervix-benchmark` complete report equality through the production TOML file writer and reader, with bit-exact percentiles | three to six batch targets and relay buffers each, all execution-unit kinds, optional physical nodes, escaped Unicode labels, signed zeros, subnormal/normal/extreme finite percentiles and signed-TOML integer boundaries, v1 | 256 | 1024 bytes |
| `crypto-p256-keys` | `nervix-crypto` complete PKCS#8 DER equality, public-point/coordinate equality and signing capability through import/export | valid nonzero P-256 scalars from up to 32 bytes, v1 | 128 | 32 bytes |
| `crypto-p256-signatures` | `nervix-crypto` fixed P-256/SHA-256 signatures bind the complete message and public key, refuse flipped message/signature bits and preserve all 64 signature bytes | binary messages, including empty and 4096-byte boundaries, v1 | 128 | 4096 bytes |
| `crypto-sha2-digests` | `nervix-crypto` complete SHA-256/SHA-512 equality against independent RustCrypto digests and incremental SHA-256 segmentation equality | arbitrary binary inputs and updates split at 1, 7, 64 and 128 bytes, v1 | 256 | 4096 bytes |
| `crypto-aes256-gcm` | `nervix-crypto` AES-256-GCM opens exactly what its sealer sealed, never repeats a sealer's nonce and refuses any flipped sealed bit or changed associated data | binary keys, up to several plaintexts and associated data, v1 | 128 | 4096 bytes |
| `crypto-aes256-gcm-random-nonce` | `nervix-crypto` AES-256-GCM with module-generated nonces opens exactly what its sealer sealed under the nonce the module returned, counts every invocation and refuses any flipped sealed bit or changed associated data | binary keys, up to several plaintexts and associated data, v1 | 128 | 4096 bytes |
| `crypto-aes256-key-wrap` | `nervix-crypto` SP 800-38F KW restores the complete data key and refuses any flipped wrapped bit | binary key-encryption keys and data keys, v1 | 128 | 128 bytes |
| `crypto-kbkdf-hmac` | `nervix-crypto` SP 800-108 counter-mode HMAC-SHA-256 derivation is deterministic and binds its fixed input, and full-width HMAC-SHA-256 tags verify exactly their message | binary secrets, including empty, and pairs of fixed inputs, v1 | 128 | 4096 bytes |
| `storage-keys-selector-encoding` | `nervix-storage-keys` lossless typed decoding of the canonical selector encoding, the selector bound, and equal encodings exactly for equal selectors | pairs of selectors of text, bytes, signed, unsigned and boolean components, v1 | 256 | 4096 bytes |
| `storage-keys-document-limits` | `nervix-storage-keys` exact too-large and too-many-secrets refusals and complete acceptance within both limits | documents of up to 7 dictionary entries with up to 8 generations and an optional metadata secret, v1 | 256 | 64 bytes |
| `storage-keys-replacement-classes` | `nervix-storage-keys` whole refusal of a changed generation and each generation's exact bytes or failure class after a replacement | up to 8 generations, each held or not and read as a secret, missing, denied or invalid, v1 | 256 | 256 bytes |
| `storage-keys-wrapped-metadata` | `nervix-storage-keys` complete wrapped metadata document equality through its production JSON encoding and decoding, within the document bound | valid scopes and authority names with JSON-escaped and Unicode text, local, Vault, AWS KMS, Google Cloud KMS and Azure authorities, a Vault key's mount and optional namespace, key ARNs of every ARN character up to the 256-byte bound, Cloud KMS keys with the versions that wrapped them, wrapped secrets of 1 to 8192 bytes and every binding, v5 | 256 | 16384 bytes |
| `storage-keys-wrapped-metadata-malformed` | `nervix-storage-keys` arbitrary bytes are refused with a typed error and no panic, and an accepted document encodes to itself | arbitrary bytes, v5 | 256 | 4096 bytes |
| `storage-keys-providers-config` | `nervix-storage-keys` every provider and key of a valid providers configuration reads back with its exact settings | local sources; Vault addresses, namespaces, mounts, token files and CA files; AWS KMS providers with generated region codes, 12-digit accounts, optional profiles, HTTPS endpoints with and without ports (HTTPS's own port included), CA files and timeouts, and key IDs of visible ASCII; Azure vaults, tenants, identities and logical to remote key names, v4 | 256 | 4096 bytes |
| `storage-keys-providers-config-malformed` | `nervix-storage-keys` arbitrary bytes are refused with a typed error and no panic, each accepted local, AWS KMS or Azure provider declares a key, and each accepted Vault provider names its token and CA files | arbitrary bytes, v5 | 256 | 4096 bytes |
| `storage-keys-association-encoding` | `nervix-storage-keys` lossless decoding of the association encoding the binding derives from, and equal encodings exactly for equal associations | pairs of scopes and local, Vault, AWS KMS, Google Cloud KMS or Azure authority records, with Vault mounts and optional namespaces and key ARNs of every ARN character up to the 256-byte bound, v5 | 256 | 2048 bytes |
| `storage-keys-aws-kms-answers` | `nervix-storage-keys` each `GenerateDataKey`, `Encrypt` and `Decrypt` answer read as its exact plaintext and ciphertext, or refused with the first problem the authority's checks find, against an oracle of their order | answers naming no key, the requested key or another, with absent plaintexts and ciphertexts and every length either side of the 32-byte plaintext and the 1 to 8192-byte ciphertext bounds, v1 | 256 | 16384 bytes |
| `storage-keys-aws-kms-descriptions` | `nervix-storage-keys` a `DescribeKey` answer gives its key ARN exactly when the key is an enabled customer-managed symmetric encryption key of the provider's account, and otherwise its first refusal, against an oracle of the rules in order | each field of the key's metadata absent or any of its values: valid and invalid ARNs, the provider's account and another, key specs, usages, managers and states, v1 | 256 | 64 bytes |
| `storage-keys-azure-operation-response` | `nervix-storage-keys` accepted Azure wrapping responses name the expected version, use the chosen algorithm if supplied, and preserve the exact bytes | arbitrary response bytes and representative JSON, v1 | 256 | 4096 bytes |
| `storage-keys-vault-transit-answers` | `nervix-storage-keys` a served Transit answer gives back its exact 32-byte secret and its whole ciphertext as Vault wrote it, and a ciphertext outside a wrapped secret's bound is refused as malformed | 32-byte plaintexts, arbitrary ciphertext text, key versions and unread warnings inside Vault's response envelope, v1 | 256 | 16384 bytes |
| `storage-keys-vault-transit-answers-malformed` | `nervix-storage-keys` arbitrary bytes under any status are refused or read without a panic, and only a `200 OK` answer is read | arbitrary statuses and bytes, v1 | 256 | 4096 bytes |
| `storage-keys-google-cloud-kms-names` | `nervix-storage-keys` exact reading of Cloud KMS CryptoKey and version resource names, and refusal of another key's version | keys of valid generated project, location, key ring and key identifiers and their versions, v1 | 256 | 1024 bytes |
| `storage-keys-google-cloud-kms-names-malformed` | `nervix-storage-keys` arbitrary text is refused as a project, key or version name with a typed error and no panic, and an accepted name reads back exactly | arbitrary text, v1 | 256 | 1024 bytes |
| `storage-keys-google-cloud-kms-answers` | `nervix-storage-keys` a Cloud KMS Encrypt or Decrypt answer is used exactly when every checksum, verification, version, protection and size check holds, yielding its exact data | answers with matching, wrong and missing checksums, own, foreign and arbitrary versions, every verification and protection level, v1 | 256 | 9216 bytes |
| `storage-keys-google-cloud-kms-declaration` | `nervix-storage-keys` a Google Cloud KMS provider declaration reads back every member exactly | endpoints, projects, metadata and access-token credentials, optional certificate-authority files and bounds, v1 | 256 | 4096 bytes |
| `nats-subject-grammar` | `nervix-models` accepted subscription names obey Nervix's byte, character and token bounds; accepted publication names are literal subscription names | bounded malformed subject text with separators, wildcards, whitespace, controls and UTF-8, v1 | 256 | 1152 bytes |
| `nats-user-authentication` | `nervix-connector-nats` compares every seed byte and exact seed/public-key encoding with the independent SDK, preserves its credentials JWT and signs nonces that the SDK verifies | 32-byte user seeds and nonces up to 64 bytes, directly and in decorated credentials, v2 | 256 | 128 bytes |
| `nats-authentication-malformed` | `nervix-connector-nats` preserves typed, value-free refusals for malformed user seeds and credentials, including the driver's parser cause | 32-byte seeds with length, base32, checksum, identity and reserved-prefix corruptions; missing, empty and incomplete credentials sections, v1 | 256 | 128 bytes |
| `client-emitter-wire` | `nervix-client-wire` native emitter frame round-trip equality | all current request, reply, refusal and settlement variants, every open refusal with each refusal recovery, with bounded exact schema, window, identity, branch and batch fields, v4 | 256 | 128 bytes |
| `client-state-inspection` | `nervix-client-wire` complete bounded envelope equality, flat `StateTablePage` with scoped columns, independently verified Row frames and exact typed cells | domain-node and cluster-license scopes, origins, source fingerprints, sections, flat state tables with an `ordering_key` column beside a `state` column of the same name, counts including private and shared input bytes, continuations and every typed refusal with optional detail, v33 | 128 | 512 bytes |
| `client-state-inspection-malformed` | `nervix-client-wire` arbitrary or mutated flat state-table reply frames fail with typed verification/decode errors and never panic | arbitrary and mutated valid state-table wire frames, v1 | 256 | 1024 bytes |
| `state-inspection-cursor` | `nervix-server` canonical bounded cursor encoding and decoding equality inside its seal | schema, captured source identity, table/WHERE scope and unit/branch/offset position, v32 | 128 | 512 bytes |
| `state-inspection-sealed-continuation` | `nervix-server` a sealed continuation opens through any node for exactly the read it was sealed for, under the secret it was sealed with, keeps its complete cursor, and refuses any changed character, shortened token or other read | cursors of every inspected kind, reads of every kind, domain, entity, table, canonical WHERE and selector, issuers and start identities, secret generations and secret bytes, v2 | 128 | 512 bytes |
| `state-inspection-sealed-continuation-malformed` | `nervix-server` arbitrary text handed back as a continuation is refused as stale and never opens | arbitrary bounded text, v1 | 256 | 1024 bytes |
| `interconnect-state-inspection` | `nervix-interconnect` admitted page, partition census and filtered page request/reply rkyv equality | complete names, bounds, selector/position, WHERE condition, examined offsets, inherited origin witnesses and exclusions, process origin, the caller's remaining time, counts including resident state memory, body digest and container layout, v34 | 128 | 512 bytes |
| `interconnect-processor-state-inspection` | `nervix-interconnect` admitted processor page request and descriptor rkyv equality, bit for bit | inferencer tensor-index sections, deduplicator, window processor, reorderer and correlator names, bounds, table, WHERE condition, examined offsets, selector/position, partition exclusions and complete direct or inherited catalogs with native partition, epoch and unit, the caller's remaining time, process origin, counts including resident state memory, row runs with typed branch keys, section fields and every body identity in order, v34 | 128 | 1024 bytes |
| `interconnect-state-inspection-malformed` | `nervix-interconnect` arbitrary bytes decoded as materialized or processor state-inspection page requests or replies fail with typed rkyv errors or round-trip canonically without panicking | arbitrary bounded byte slices across all four page request/reply wire types, v2 | 256 | 1024 bytes |
| `client-requests` | `nervix-client-wire` complete client request equality | every current request family, emitter, schema-field, generator materialized-relay and placement-member choice targets, identities, positions, schemas, a restoration's expected schema, a producer's credit request and the credit each batch names, and opaque I/O payloads, progress intervals absent, at 100 milliseconds, at the field's maximum and between, v40 | 128 | 2048 bytes |
| `client-replies` | `nervix-client-wire` complete reply equality | every reply family, dispositions, typed subscribe and clock attach refusals, every producer, consumer and subscription open refusal with each refusal recovery, ordered diagnostics and structured command metadata, including every WASM state stream record with every checkpoint stage, reset scope, phase, reason and readiness, recovery outcome and rejection, guest-state descriptions with generated sensitive section fields and a failure at every render stage, entry counts, continuation and pinned binding, and a progress report for every reply's request that decodes as progress and never as a reply, typed label owner union, drop reports and stop reports of every kind, every DESCRIBE stream record with each unit result and an inferencer unit's session counts, a producer's credit granted or not granted with every typed refusal, v56 | 128 | 4096 bytes |
| `client-events` | `nervix-client-wire` complete event equality and retained graph ownership | every unsolicited event, checked opening bounds and pacing with and without a retry validity, gRPC metadata and pre-admission offers, every notice level and kind with and without a typed error of every class and node kind, a refused open's availability of every kind with its request identity, discovery with every domain status, stopping included, clocks and opaque graph text, v40 | 128 | 2048 bytes |
| `client-streams` | `nervix-client-wire` complete stream equality and shared chunk ownership | all upload failures including identity conflict, download and restore roots and outcomes with their drop and stop reports, v36 | 128 | 2048 bytes |
| `client-published-processor-sections` | production session codec keeps typed key, window header/accumulator and inference header/state sections | bit-exact F32 values of a fixed-size state field, its redaction, exact U64 facts, nullable sequence/lifetime/deadline, timestamp extremes and key redaction, v8 | 128 | 512 bytes |
| `interconnect-wasm-state-inspection` | `nervix-interconnect` admitted WASM state page request and typed stream frame rkyv equality | complete names, selector, resume key, entry limit, section and byte budgets, remaining duration, process origin, lifetimes, resets, complete counts, every branch entry's checkpoint, recovery and guest-state description, and actual-unit inherited diagnostic facts, v26 | 128 | 512 bytes |
| `wasm-state-inspection-cursor` | `nervix-server` canonical bounded WASM cursor encoding and decoding equality inside its seal | control revision, unit and unparametrized or fingerprinted last entry key, v21 | 128 | 512 bytes |
| `completion-page-continuations` | `nervix-server` a completion page continuation keeps its revision, position and both digests through its text and re-encodes to it; paging with issued continuations returns every candidate once and in order | completion inputs, cursors and domains, revisions and positions at their extremes, page sizes 1 through 100 and up to 24 suggestions, v12 | 128 | 1024 bytes |
| `completion-page-cursors-malformed` | `nervix-server` cursor text continues a completion page exactly when it decodes to a continuation that basis issued within its candidates, never panics, and then continues no basis of another revision, query or candidate set | arbitrary text and issued continuations kept, truncated, extended, damaged by a replaced, deleted or inserted character, of another revision or digest, or respelled, v12 | 256 | 1024 bytes |
| `choice-page-continuations` | `nervix-server` a choice page continuation keeps its revision, position and both digests through its text and re-encodes to it; paging with issued continuations returns every choice once and in order | choice targets, dependencies and choices of every value kind, searches, content digests, revisions and positions at their extremes, page sizes 1 through 100 and up to 24 choices, v12 | 128 | 1024 bytes |
| `choice-page-cursors-malformed` | `nervix-server` cursor text continues a choice page exactly when it decodes to a continuation that basis issued within its choices, never panics, and then continues no basis of another revision, question, content or choice set | arbitrary text and issued continuations kept, truncated, extended, damaged by a replaced, deleted or inserted character, of another revision or digest, or respelled, v12 | 256 | 1024 bytes |
| `client-upload-archives` | `nervix-client-core` complete directory tree and deterministic archive bytes against an independent tar decoder | empty directories, nested and GNU long paths, arbitrary file bytes and block boundaries, v1 | 128 | 4096 bytes |
| `client-reply-transfer` | `nervix-client-wire` exact segmentation bytes, reply equality and rejected append isolation | single frames and ordered transfers, incorrect identities and duplicates, v12 | 128 | 256 bytes |
| `client-row-views` | `nervix-client-wire` complete retained Row views | all scalar cells, decimals of any digits in both widths alone and as list elements, nested vectors, fixed arrays, nulls, redaction, branches and float bits, v32 | 128 | 512 bytes |
| `client-arbitrary-frames` | `nervix-client-wire` typed verification and decoding within budgets | arbitrary bytes at all eight frame roots, v3 | 256 | 16385 bytes |
| `client-frame-corruption` | `nervix-client-wire` typed verification and decoding within budgets | current frame truncation, bit, offset, length and size mutations, v3 | 256 | 64 bytes |
| `client-discriminators` | `nervix-client-wire` validate discriminants before accessing union members | all byte-valued request tags, v3 | 256 | 64 bytes |
| `client-arrow-rows` | `nervix-server` Arrow logical values and validity against production Row views | scalar columns, nullable and nested lists, arrays, selected rows, branches with every supported key field type, a decimal of each storage width, frame splitting and explicit redaction, v33 | 128 | 512 bytes |
| `client-arrow-selection` | `nervix-server` whole-input typed rejection without partial output | invalid row bounds, order, duplicates and branch alignment, v33 | 128 | 512 bytes |
| `client-binding-rows` | `nervix-client-ffi` complete column values and retained frame ownership | native scalar bits, the words of a decimal of each width, states, string/bytes offsets, branch keys and nested cells, v5 | 128 | 512 bytes |
| `client-ffi-field-descriptors` | `nervix-client-ffi` field descriptor ABI equality both ways: a host's level-by-level description becomes the complete original field, and the field and level accessors read back its canonical description as the header's `nx_type` values | every scalar, a `DECIMAL` of any declared digits through the decimal calls included, inside 0 to 32 `LIST` and `FIXED_LIST` levels of 1 to `INT32_MAX` elements, either nullability and sensitivity, names from the whole name rule spelled in any letter case, v33 | 256 | 2048 bytes |
| `client-ffi-field-descriptors-malformed` | `nervix-client-ffi` invalid-argument refusal that leaves the field list as the accepted calls built it | unknown types, lengths on scalar and `LIST` levels, empty and oversized `FIXED_LIST` levels, a bare `DECIMAL` level, `DECIMAL` digits no decimal declares, a 33rd list, refused names, elements without an open field, fields before the open one's element, an open last field, and reads past a field's last level or past the last field, v33 | 256 | 4096 bytes |
| `client-host-arrow-columns` | `nervix-client-host` complete batch equality, down to the canonical Arrow IPC stream, after the batch exports its row schema, its rows as one struct array and a stream of itself through the Arrow C data interface and imports back through the array and through the stream | up to six rows of one to four nullable or required, sensitive or not columns of every scalar, decimals of any digits and values at their edges included, inside up to two `LIST` and `FIXED_LIST` levels of one to three elements, every fixed-width bit pattern, UTF-8 text with NUL and arbitrary bytes, v3 | 256 | 512 bytes |
| `client-host-typed-field-descriptors` | `nervix-client-host` typed field description equality: a binding's level-by-level description of `FieldType` levels becomes the complete original field, and every scalar level names its scalar back through its type's kind | every scalar, a decimal described with its digits included, inside 0 to 32 `LIST` and `FIXED_LIST` levels of 1 to `INT32_MAX` elements, either nullability and sensitivity, names from the whole name rule, v31 | 256 | 2048 bytes |
| `client-host-inspection-views` | `nervix-client-host` complete current envelope, JSON and typed metadata, flat `StateTablePage` with scoped columns, shared verified frame bytes, schema identity and retained lifetime, and every distinct refusal with optional detail | domain-node and cluster-license scopes, all execution unit kinds with full indices, either origin stage, flat state tables, arbitrary u64 values with float/timestamp boundaries, sensitive/null cells and branch keys, opaque continuation, v4 | 64 | 32 bytes |
| `client-python-inspection-enums` | `nervix-client-python` complete variant equality through both native enum conversions; host vocabulary/refusal tests check canonical names/codes independently | all twelve refusal variants, both origin stages, all three unit kinds and all four column scopes, v3 | 32 | 8 bytes |
| `client-host-command-reports` | `nervix-client-host` drop report and stop report rebuilt from the host views equal the originals, in declared order, after their outcome is gone | the generated reports of `client-wire-command-reports`, v3 | 256 | 512 bytes |
| `client-python-command-reports` | `nervix-client-python` complete text of both reports read back from the Python classes and enumerations | the generated reports of `client-wire-command-reports`, v7 | 128 | 512 bytes |
| `client-jvm-command-reports` | `nervix-client-jvm` complete text of both reports read back from the Java records the JNI arrays decode into, after their outcome closes | the generated reports of `client-wire-command-reports`, each present or absent, v6 | 128 | 512 bytes |
| `client-jvm-columns` | `nervix-client-jvm` complete Java builder/reader and IPC equality through the current JNI implementations registered in an embedded JVM, including derived direct-buffer ownership | all scalar widths and float bit patterns, UTF-8/NUL and byte columns, decimals of each width alone and in a list read back as exact `BigDecimal`s, nullable/sensitive fields, up to six rows and list/fixed-list columns, v2 | 256 | 1024 bytes |
| `client-jvm-fields` | `nervix-client-jvm` complete Java field descriptions and the snapshot leased by endpoint opens | one to four fields, every scalar, decimals of any digits included, inside up to four list/fixed-list levels of one to four elements, both nullability and sensitivity, v2 | 256 | 256 bytes |
| `client-ruby-columns` | `nervix-client-ruby` complete native Ruby builder/reader and IPC logical-value equality | every scalar width and significant float bit, UTF-8/NUL, binary bytes, decimals of each width read back as exact `BigDecimal`s, nullable/sensitive fields, zero to seven rows and nested list/fixed-list columns, v2 | 256 | 1024 bytes |
| `client-ruby-fields` | `nervix-client-ruby` complete field descriptions and immutable snapshots | zero to seven fields, every scalar, decimals of any digits included, under up to three list/fixed-list levels of one to four elements, both flags and complete order, v2 | 256 | 256 bytes |
| `client-processor-choice-request` | `nervix-client-wire` processor choice request round-trip equality | current targets with relay context, search, page and identity, v1 | 128 | 32 bytes |
| `plexus-expression` | `nervix-plexus` expression render and reparse equality through a statement and the standalone expression, expression-list and route-construction readers | Plexus expressions of every form, including all four conversions with and without a type argument and the totals with and without a written result type, v46 | 256 | 512 bytes |
| `connector-entity-presentation` | `nervix-plexus` declared phrases and ordered inspection rows, canonical reparsing to the complete configured Model | every current ingestor and emitter entity, options, modes, push-source rate limits, lost in-flight actions, headers, mappings, the ingestor's own and its routes' error arms and an emitter's error arms, v67 | 128 | 2048 bytes |
| `console-ingestor-source-drafts` | `nervix-web-console` filled draft reconstructs the complete transport Model | every current ingestor entity, references, options, modes, rate limits, headers, quiesce and optional body limits, v46 | 128 | 2048 bytes |
| `models-ingestor-instancing` | `nervix-models` preserves fixed count and transport-partition form through production JSON and archive encoding | every positive 64-bit count, min/max and PerTransportPartition, v5 | 256 | 8 bytes |
| `models-emitter-instancing` | `nervix-models` preserves an emitter's fixed instance count and partition form through production JSON and archive encoding | every positive 64-bit count, min/max and PerPartition, v1 | 256 | 8 bytes |
| `interconnect-intake-units` | `nervix-interconnect` bounded request codec preserves exact gate selection, every drain exchange question and reading, the settled revision a gate release follows and ingestor unit, releasing admission charges | entity/unit gates, drain exchange questions of every kind with their pending and answered readings and failures, a paused domain's ending orderings, record delivery questions with their graph nodes, releases and describe requests, v39 | 256 | 128 bytes |
| `plexus-model` | `nervix-plexus` canonical `CREATE` render and client and server reparse equality | Plexus Models of every family, client emitters, optional client request limits and push-source rate limits included, v101 | 256 | 2048 bytes |
| `plexus-archive-model` | `nervix-plexus` complete ordered canonical Model equality through export, restore reads, reparse and re-export | cluster/domain archives with multiple ordered documents, every Model family, push-source rate limits, domain and user label records, v105 | 128 | 4096 bytes |
| `plexus-statement` | `nervix-plexus` canonical statement render and client and server reparse equality | Plexus statements of every form, session-only forms, state-table `SHOW ... STATE <table> [WHERE ...]` forms, client config and request-limit alterations, and push-source rate limits included, v120 | 256 | 2048 bytes |
| `plexus-statement-text` | `nervix-plexus` edited statement text is rejected with located diagnostics or reads as canonical statements | edited canonical text, including state-table reads, client config alterations and push-source rate limits, v118 | 256 | 2048 bytes |
| `plexus-emitter-envelopes` | `nervix-plexus` canonical envelope section render and shared envelope grammar reparse equality | envelope sections of every clause kind and declared property, with Plexus expressions and durations, v33 | 256 | 2048 bytes |
| `plexus-error-arms` | `nervix-plexus` canonical error arm list and alteration render and shared arm grammar reparse equality | lists of error arms and their changes with Plexus expressions and names, v4 | 256 | 4096 bytes |
| `plexus-http-response-arms` | `nervix-plexus` canonical text of every valid list of `ON RESPONSE` arms, parsed again by the statement that writes it, against the same list | both HTTP REQUEST statements, up to four arms of one to three reachable statuses or hundreds each, every outcome, `WHERE JAQ` and `CODE JAQ` programs whose text holds each quote, both and a line break, every `RESPONSE FORMAT`, an emitter's `MAX RESPONSE SIZE` in any unit, and the `ANY` arm, v2 | 256 | 256 bytes |
| `plexus-expression-text` | `nervix-plexus` edited expression text reads as the same expression, or as none, through a statement and the standalone expression, expression-list and route-construction readers | edited canonical expressions, v42 | 256 | 512 bytes |
| `plexus-duration-literal-text` | `nervix-plexus` canonical `DURATION` literal text reads back as the same value through a statement and the standalone expression reader | literal unit lengths and boundary nanoseconds from zero to the largest `DURATION`, v2 | 256 | 64 bytes |
| `plexus-duration-literal-malformed` | `nervix-plexus` duration literal text reads alike at both readers, as a value whose canonical text reads back as itself, as another expression, or as a refusal with a diagnostic, without a panic | text of duration digits, fractions, literal and refused units, misspellings, exponents and separators, v2 | 512 | 128 bytes |
| `plexus-format-document` | `nervix-plexus-format` keeps statements and comments and is idempotent | documents with gaps, comments, state-table reads, push-source rate limits and either line ending, v117 | 256 | 4096 bytes |
| `plexus-format-text` | `nervix-plexus-format` refuses unparseable text or formats it keeping its statements | edited documents with state-table reads and push-source rate limits, v116 | 256 | 4096 bytes |
| `models-names` | `nervix-models` name text, conversion, JSON, archive and Model-name widening equality | every name type, v19 | 256 | 256 bytes |
| `models-name-validation` | `nervix-models` name parsing matches the name rule; decoders accept only canonical text | arbitrary text, v16 | 256 | 256 bytes |
| `entity-label-maps` | `nervix-models` complete label-map and label-edit equality through JSON and the current archive decoders | up to seven unique ASCII keys with exact empty, Unicode, NUL and quoting-bearing values, set or removed in one edit, v2 | 256 | 128 bytes |
| `entity-label-mutations` | `nervix-models` complete equality to an independent string map after every edit | 32 edits of one or two of four keys, each set or removed, with replacement and idempotent removal, v2 | 256 | 128 bytes |
| `entity-label-decoding` | `nervix-models` current archived-key validation and JSON duplicate refusal of maps and edits with unchanged valid-archive oracles | malformed current key bytes, duplicate current assignments and a key both set and removed, with exact UTF-8 values, v2 | 256 | 32 bytes |
| `models-timestamps` | `nervix-models` integer, RFC 3339, JSON, archive and chrono equality | every signed Unix nanosecond, v4 | 256 | 64 bytes |
| `models-timestamp-text` | `nervix-models` RFC 3339 text reads as its reference instant or a typed error | generated RFC 3339 text, v4 | 256 | 64 bytes |
| `models-domain-clock` | `nervix-models` period, skew and rate value and bit equality | every period, skew and positive finite rate, v4 | 256 | 64 bytes |
| `models-domain-clock-validation` | `nervix-models` clock text and numbers read in range or fail typed; decoders refuse invalid values | arbitrary text and numbers, v4 | 256 | 64 bytes |
| `models-durations` | `nervix-models` a duration reads back from the text `humantime` writes for it; only one within one of each unit of the longest duration may be refused as too long | every duration, v1 | 256 | 16 bytes |
| `models-duration-text` | `nervix-models` duration text reads as `humantime` reads it or fails typed, and never panics | arbitrary duration text, v1 | 256 | 64 bytes |
| `duration-interchange-counts` | `nervix-duration-interchange` whole and float counts of each unit against 128-bit integer rounding and correctly rounded decimal parsing, the fitting number and the range on reading back | durations at whole units, a few nanoseconds either side of one, the range's edges and any 64 bits, under no rounding word, `ROUND`, `CEIL` and `FLOOR`, v1 | 256 | 64 bytes |
| `duration-interchange-whole-counts` | `nervix-duration-interchange` a whole count reads as its nanoseconds or is refused as outside the range | counts of each unit anywhere in 128 bits, inside the range and a step beyond either edge, v1 | 256 | 48 bytes |
| `duration-interchange-floats` | `nervix-duration-interchange` a float count reads as the whole nanoseconds its exact decimal expansion is nearest to, or is refused with the reference's reason | floats of any bit pattern and short decimals of each unit, v1 | 256 | 32 bytes |
| `duration-interchange-iso8601` | `nervix-duration-interchange` canonical ISO 8601 text built from a duration's parts, read back as the same duration | durations across the 64-bit nanosecond range, v1 | 256 | 64 bytes |
| `duration-interchange-iso8601-text` | `nervix-duration-interchange` duration text reads as a separate reading of the ISO 8601 grammar gives, or is refused with the same typed reason, and never panics; text with a count past what jiff holds for its unit is refused | text spelled through any units from durations across the 64-bit nanosecond range and a step past it, text of counts around each unit's edge of that range and around what jiff holds, with designators in either case, leading zeros and fractions of up to ten digits, both also up to three edits away, and symbols in any order, v2 | 256 | 256 bytes |
| `decimal-canonical-text` | `nervix-decimal` canonical text written from any value of any digits reads back as exactly that value under the same digits | decimals of 1 to 76 digits, both widths' edges, and values at the edges of their digits, zero and one unit either side of it, v1 | 256 | 64 bytes |
| `decimal-text-reading` | `nervix-decimal` decimal text read exactly or refused, against an independent reference reader of the same grammar: a value read only when it is the reference's exact value, refused with the reference's reason otherwise | decimal text with signs, underscores, points, exponents and more digits than a scale or precision holds, under digits of both widths, v1 | 512 | 64 bytes |
| `decimal-comparison` | `nervix-decimal` the order of two decimals of any digits, across both widths, is the order of their exact rationals under an independent big-integer reference | pairs of decimals of independently drawn digits, equal numbers of different scales, the widths' edges and values at their digits' edges, v1 | 512 | 128 bytes |
| `decimal-rescale` | `nervix-decimal` a value moves to other digits exactly or is refused naming the lost digit or the digits beyond the target's precision, against an independent big-integer reference | values of drawn digits moved to independently drawn digits of either width, v1 | 512 | 96 bytes |
| `decimal-unscaled-bytes` | `nervix-decimal` a value's unscaled bytes, 16 up to 38 digits and 32 above, read back as exactly the value, and bytes of another width or with more digits than the precision are refused | values of drawn digits and arbitrary byte strings of every width, v1 | 256 | 96 bytes |
| `clickhouse-client-tls-pairing` | `nervix-models` HTTP refuses every TLS file, HTTPS requires CA trust and paired client identity files, and each refusal names the exact offending or missing key independently of entry order | every TLS file-presence combination on HTTP and HTTPS, named, IPv4 and IPv6 hosts, positive timeouts and ports, bounded mount paths and reordered entries, v1 | 256 | 32 bytes |
| `store-encoding-declarations` | `nervix-models` every Nervix type resolves in each row store to the one encoding the store declares for its innermost scalar at its position, and every narrowing value domain names the type it narrows | every scalar type alone and nested in `ARRAY` and `VEC` lists to depth six, in all five row stores, v1 | 256 | 16 bytes |
| `models-header-model-round-trip` | `nervix-models` writes carried through a header model read back per name as the model keeps them, and the model refuses exactly the literal writes that round trip would lose | repeated and case-varied header names under every layout and name rule, v3 | 256 | 64 bytes |
| `models-arrow-types` | `nervix-models` a declared type reads back as itself from the Arrow data type it is carried as | every scalar, a `DECIMAL` of drawn digits included, and lists and fixed-length arrays of declared types to the generator's depth, array lengths up to `i32::MAX`, v2 | 256 | 64 bytes |
| `models-json-paths` | `nervix-models` path text, JSON and archive equality | paths up to the step limit, v31 | 256 | 1024 bytes |
| `models-json-path-validation` | `nervix-models` path text reaches a fixed point or fails typed; decoders admit the constructor's step counts | arbitrary path text, v4 | 256 | 512 bytes |
| `models-batch-limits` | `nervix-models` message and size limit text, JSON and archive equality | every limit and unit, v5 | 256 | 64 bytes |
| `models-batch-limit-validation` | `nervix-models` limit input reads in range or fails typed; decoders refuse out-of-range limits | arbitrary limits, v4 | 256 | 64 bytes |
| `models-stop-cuts` | `nervix-models` complete cuts of a teardown through their list, JSON and archive; the list is in entity and kind order, each once and none of nothing | up to three entities of any kind with up to three kinds each and full-width counts, v2 | 256 | 512 bytes |
| `models-stop-cut-lists` | `nervix-models` listed cuts against a reference sum: one count for each entity and kind, directly and from JSON | up to eight entries of two entities and two kinds in any order, with repeats, zero and full-width counts, v6 | 256 | 512 bytes |
| `models-sqs-receive-windows` | `nervix-models` SQS receive window number, text, JSON and archive equality | every window from 1 to 10, v2 | 256 | 16 bytes |
| `models-sqs-receive-window-validation` | `nervix-models` window input reads in range or fails typed; decoders refuse windows outside 1 to 10 | arbitrary counts up to 256, v2 | 256 | 16 bytes |
| `models-identities` | `nervix-models` execution reference, upload identity, endpoint and pool-bound equality | valid identities, v4 | 256 | 512 bytes |
| `models-identity-validation` | `nervix-models` identity parsers and decoders accept exactly their rule | arbitrary identity text and bounds, v4 | 256 | 512 bytes |
| `models-connector-declarations` | `nervix-models` a generated ingestor and emitter state only what their entity declares: a declared mode with its required option choices, honored quiesce and rate-limit clauses, a lost-in-flight action where every transport requires one and none where it is refused, the declared body form and exact type contract for direct values, admitted batching, instances only where the entity runs several and a client of a declared connector | ingestors and emitters of every connector entity, v72 | 256 | 2048 bytes |
| `connector-declared-events` | `nervix-models` complete ordered event projection to JSON and the displayed closed vocabulary | current ingestor and emitter declarations, v1 | 128 | 32 bytes |
| `client-config-schema` | `nervix-models` complete client settings blocks through JSON and archive, valid settings for each use, idempotent defaults that preserve authored entries, and idempotent public inspection | every current client schema with its declared key placement, delegated driver keys in shared or use-specific blocks, omitted defaults, zero or one mutually exclusive authentication key, scheme-restricted and scheme-bound keys, percent-encoded headers and bounded type-valid TCP intervals, nonnegative millisecond lifetimes and whole-second maximum ages, string, boolean, integer, URL, host-and-port URL, `host:port` addresses with name and literal hosts, scheme-restricted driver address, driver URLs with Nervix-owned query options and the keys conditioned on them, choices and Booleans and the keys conditioned on them, the Booleans written in either letter case, file and level-template values, including named secret keys, MQTT keep-alive and publish admission bounds, the Postgres statement deadline, the Pulsar token and paired client certificate files, and a listening ZeroMQ client's connection limit and handshake deadline, v36 | 256 | 1024 bytes |
| `models-archived-models` | `nervix-models` Model and statement archive equality, resource-version widening and pinning | vocabulary Models and statements of every family and form, including push-source rate limits, ordered client settings blocks and full-width counts, named deduplicator key schemas and ordered assignments, conversion functions with optional written types, v110 | 256 | 4096 bytes |
| `models-archived-counts` | `nervix-models` count-bearing Model, statement, transaction identity and WASM unit inspection and page archive equality | zero where permitted, `u32::MAX + 1`, `u64::MAX` and generated native counts; entry, checkpoint-stage and recovery-outcome counts, v8 | 256 | 16 bytes |
| `scheduled-units` | `nervix-models` complete equality of a domain's Models and of each unit's record through archive encoding | declared current Single, Partition and Instance units, including parametrizer partitions, with independent placements, state lifetimes and record generations, and parametrizer partition epochs settled or in a transition, v42 | 256 | 128 bytes |
| `domain-writes` | `nervix-models` the writes between two states of one domain turn the first into exactly the second, name no unit both place alike, are empty only for equal states, and restore from their archive with complete equality, and the writes that create a state hold the whole of it | absent, equal, singly moved and independently generated domains of up to three nodes with a placement group and parametrizer partition epochs, v8 | 256 | 512 bytes |
| `consensus-archived-counts` | `nervix-consensus` complete record equality through the production bounded storage codec | transaction commands, limits, positions, progress, failures, outcomes, plan and report headers with boundary and generated counts, v17 | 256 | 16 bytes |
| `registry-archived-models` | `nervix-server` complete Model equality through the registry's sealed storage codec | every vocabulary Model family with pinned resource versions, push-source rate limits and full-width counts, v94 | 256 | 4096 bytes |
| `inferencer-state-sections` | `nervix-server` one `state` row per branch beside its header, each field's declared Arrow type and float-bit equality through native restore and the production inspection page builder | one to three scalar or fixed-size array fields of rank up to two with axes of one to three, one or two branches, every F32 bit pattern, v1 | 64 | 1024 bytes |
| `inferencer-tensor-columns` | `nervix-server` complete Arrow schema, each message's shape, message/element order and float-bit equality through public tensor output encoding and message input extraction | one to three messages per column, rank zero through four, fixed axes of one to four, dynamic axes and empty terminal vectors that differ per message, every F32 bit pattern, v2 | 256 | 2048 bytes |
| `execution-revision-units` | `nervix-server` a revision preserves every declared partition placement, and moving one unit reassigns that unit alone and changes its ownership base and target alone; another observed topology changes every unit's base and no unit's target | current named parametrizations with two to eight partitions, a generated moved unit and a generated observed topology, v5 | 256 | 128 bytes |
| `branch-partition-hops` | `nervix-server` each relay and junction hop preserves the named parametrization and the partition of each generated key | validated corridors with one to four junctions, one to eight partitions and eight tenant keys, v2 | 128 | 32 bytes |
| `hop-class-observation` | `nervix-server` the policies each placement hop admits while an inherited parametrizer awaits its topology equal those it admits under every observed count, a committed rule never fails when the count is observed, and no hop is a route from error arms | validated graphs over a direct, inherited or grouped parametrizer of one to four partitions, with every reader and emitter instancing form, up to two junctions, a reingestor, error arms and a domain-wide policy, observed with one to six transport partitions, v1 | 128 | 32 bytes |
| `registry-graph-loops` | `nervix-server` the loop search names a loop exactly when petgraph finds a cycle through the hops the nodes declare, and the loop it names is a closed walk of those hops that starts at its first relay | up to six junctions, correlators and generators over five relays, with routes, error arms of routes and of nodes, correlation timeouts and state reads, v1 | 512 | 64 bytes |
| `registry-entity-hold-order` | `nervix-server` the phases of an alteration's hold drain every affected node before its rows would meet a relay the hold has closed, its ingestors before any relay closes, close exactly the relays the alteration has to hold, and are as few as any such order needs; a planned move holds every running member of the placement group it moves and no node the change creates; its phases drain the same nodes as safely, hold exactly the relays the move has to hold, close each only with a moved node that reads it, and drain only the moved units, its ingestors first exactly when their rows reach a held relay or a moved node of another cluster node can hold them; either asks exactly the cluster nodes on which a record of an affected ingestor can wait for its acknowledgement, each for the graph nodes that can hold one there and the relays those read it from | up to seven junctions, some `DETACHED`, generators and ingestors over six relays without a loop, with one or two inputs and own error arms, on three cluster nodes, any of them affected, or created by the change in one placement group with the affected ones, v3 | 512 | 96 bytes |
| `runtime-window-archived-counts` | `nervix-server` histogram delayed-removal archive equality | current removals with arbitrary expiry and boundary and generated bucket indices, v5 | 256 | 32 bytes |
| `cluster-parameters` | `nervix-models` complete validated archive and JSON equality of the committed parameter record | all 41 class-typed parameters including coherent ACK timing, four entity-label limits, the UDF compile budget and resolved TLS lists, every duration nanosecond, byte limit and count, boundary values and revision identities, v20 | 256 | 384 bytes |
| `models-iceberg-declarations` | `nervix-models` complete namespace equality through JSON and archive, preserved level spelling and backend/connector-kind conversion equality | case-preserving namespaces of one to 128 bytes with nonempty dot-separated levels and every Iceberg storage backend, v1 | 256 | 128 bytes |
| `models-emitter-envelopes` | `nervix-models` complete emitter envelope equality through JSON and archive | envelopes of every clause kind, durations, expressions and properties of any name in written order, v32 | 256 | 1024 bytes |
| `models-error-arms` | `nervix-models` complete error arm list and alteration equality through JSON and archive | lists of error arms of every class selector, condition, action and ending, and their changes by position or as a whole, v4 | 256 | 2048 bytes |
| `models-message-error-operations` | `nervix-models` exact operation equality through its JSON and record field names | every current message error operation, v1 | 128 | 1 byte |
| `runtime-parametrization-outcomes` | `nervix-server` batch and single-row branch-key outcomes match checked signed division, with complete typed errors | up to seven rows with signed operands, zero divisors and the signed overflow boundary, v1 | 64 | 8 bytes |
| `backup-record-manifest` | `nervix-backup` All current archive records and manifests preserve complete users, lifecycle, catalog, cut metadata, ordered section identities and native-width values through their owning codecs. | all thirteen current record kinds including inferencer descriptors and tensor values, lifecycle/catalog variants, every cut, full-width counters and ordered metadata, absent or present Kafka applied-start generation, inferencer descriptors and ordered raw tensor sections, source UUIDv4 provenance, v43 | 256 | 4096 bytes |
| `backup-runtime-state-records` | `nervix-backup` Current WASM and materialized descriptors, typed materialized identities, Kafka offsets with their optional applied-start generation, and branch lifecycle records decode from their own encoding to complete equal values. | guest/materialized descriptors and identities, empty/multi-partition offsets and ordered branch lifecycle with bit-exact nested fields, absent or present Kafka applied-start generation, v35 | 256 | 4096 bytes |
| `backup-materialized-identities` | `nervix-backup` complete materialized descriptors and ordered scalar identity group equality | empty and one-to-four-group generations, unparametrized and parametrized identities, nested typed fields, float bits and per-row watermarks, v35 | 256 | 2048 bytes |
| `backup-materialized-columns` | `nervix-server` exact-schema Arrow/native generation fidelity and stored checkpoint re-export | nullable, sensitive, nested and byte columns; complete headers, ordered identities and original stored Arrow bytes, v8 | 128 | 4096 bytes |
| `backup-branch-state-descriptors` | `nervix-backup` complete deduplicator and window descriptor equality | empty, unparametrized and parametrized keyspaces and windows, branch incarnations, model digests, row sequences and watermarks, group counts and delayed histogram removals, v35 | 256 | 4096 bytes |
| `backup-deduplicator-keys` | `nervix-server` typed Arrow key group and restored keyspace fidelity, the streamed checkpoint byte-identical to the runtime's encoding of the same keys, and the room counted from the archive against what the conversion takes | every `DEDUPLICATE ON` key type with nulls, narrow integers, arbitrary float bit patterns, text, bytes, datetimes, decimals of both widths and fixed and variable nested lists with exact Arrow identity, repeated keys, keyspaces with and without a branch incarnation and bounded groups, v5 | 128 | 2048 bytes |
| `backup-deduplicator-key-schema-malformed` | `nervix-server` refuses a named key group under a foreign schema and releases its memory charges | wrong field name, order, nested width or timestamp nullability, v2 | 64 | 16 bytes |
| `named-deduplicator-inspection-fields` | `nervix-server` preserves the complete inspected key field list and refuses incompatible owner types | exact names, nested types, optionality, sensitivity and first free first-seen column, v2 | 128 | 256 bytes |
| `deduplicator-keyspace-admission` | `nervix-server` deduplicator keyspace operation sequences against a reference of the deduplication contract and against a keyspace that never saw the rows without a key: each row's admission, the keys a batch reserves and a failed dispatch gives back, and the keys held | up to 32 steps of batches of one to six rows, whose one or two key parts each hold a null or one of three integer or text values and fail in about one row of four, clock advances of up to 25 ns across a `MAX TIME` of 1 to 20 ns, and failed dispatches, v2 | 256 | 1024 bytes |
| `named-reorderer-inspection-fields` | `nervix-server` keeps a reorderer's held row, ordering key and appended columns apart in the `pending` table and refuses incompatible owner key types | row fields, route and timing `state` columns under their first free names, exact key names, nested types, optionality and sensitivity as `ordering_key` columns, distinct display names when names coincide across all three, v3 | 128 | 512 bytes |
| `reorderer-schema-order-keys` | `nervix-server` release order of production-computed reorderer keys against an independent oracle | one to three required and optional integer, text and integer-vector key fields, every permutation of the order `SET` writes them, nulls, empty and prefix lists and ties across up to eight rows, v1 | 128 | 512 bytes |
| `backup-window-groups` | `nervix-server` window input and argument group and native checkpoint fidelity with equal aggregates | up to 192 admissions and interleaved steps over nullable integer, string and boolean arguments plus required nested vectors of integer pairs and exact `COLLECT_VEC` output, concrete multi-type keys with bit-exact finite floats and fixed-offset datetimes, every exact aggregate family and a delayed histogram percentile, bounded groups sealed whole or split under generated identity limits, one-row groups over windows of up to 48 rows, v7 | 64 | 1024 bytes |
| `backup-inferencer-values` | `nervix-backup` Complete inference descriptor equality and exact ordered F32 bit preservation through raw tensor encoding. | typed identities, scalar and multidimensional shapes, full-width incarnations/revisions, signed zero, infinities and NaN payloads, v8 | 128 | 1024 bytes |
| `backup-inferencer-malformed` | `nervix-backup` Typed refusal of invalid current inference descriptors and truncated, trailing or oversized raw values. | invalid fields/branch presence, zero lifetimes, shape overflow, exact length and bounded arbitrary record input, v8 | 128 | 1024 bytes |
| `backup-complete-archives` | `nervix-backup` Every promised current record, ordered section, length, digest and raw payload, including deduplicator key and window row and argument groups, survives export, extraction, restore reads and deterministic re-export under cluster/domain and resource/state options. | cluster/domain scopes, resources included/omitted, every cut and supported state kind, empty/unparametrized/multi-group materialized generations with valid Arrow columns, deduplicator key groups and window row and argument groups, synthetic raw payloads at tar block boundaries and long paths, absent or present Kafka applied-start generation, inferencer descriptors and ordered raw tensor sections, source UUIDv4 provenance, exact domain, logical resource and user labels, v44 | 256 | 4096 bytes |
| `backup-malformed-records` | `nervix-backup` Bounded current malformed records and headers return safe typed owning errors and free every decoding allocation; accepted records preserve their complete value through re-encoding. | all thirteen kinds including partition topology and inferencer descriptors, truncated/altered headers, invalid current fields and bounded arbitrary bytes, absent or present Kafka applied-start generation, inferencer descriptors and ordered raw tensor sections, source UUIDv4 provenance, current domain and user record shapes, v44 | 256 | 4096 bytes |
| `backup-corrupt-archives` | `nervix-backup` Changed current section lengths, digests, kinds, order, membership and record bytes, missing or misplaced deduplicator and window groups, or truncated sections fail before verified archive contents reach restore installation. | changed lengths/digests/kinds, reordered/missing/extra sections, invalid records, materialized, deduplicator and window group metadata/membership, damaged Arrow sections, truncation and bounded arbitrary tar inputs, absent or present Kafka applied-start generation, inferencer descriptors and ordered raw tensor sections, source UUIDv4 provenance, labeled catalog and user records, v45 | 256 | 4096 bytes |
| `console-label-drafts` | `nervix-web-console` creation label rows lower to the exact set, and a label edit lowers to the one `SET LABELS` edit whose result is the intended set | created rows and an edit of a read set with kept, changed, removed and added labels of exact empty, Unicode, NUL and quoting-bearing values, v2 | 256 | 64 bytes |
| `console-pending-backups` | `nervix-web-console` pending backup entry and tab storage round-trip equality, with forgetting only by its own reference | any execution reference and query text, no domain or one in any spelling the name rule admits, recorded over an earlier record, v32 | 256 | 1024 bytes |
| `console-pending-backups-malformed` | `nervix-web-console` exact read-back or refusal of a tab's stored record, which a refusal forgets while other entries stay | missing, canonical, edited, upper-cased and drawn reference, query and domain entries beside an unrelated entry, v32 | 256 | 1024 bytes |
| `console-restore-drafts` | `nervix-web-console` restore draft lowering equality and existing-user option text | every `RESTORE` scope, source, mode, runtime state and lifecycle, domains in any spelling the name rule admits, every policy, v32 | 256 | 512 bytes |
| `console-client-drafts` | `nervix-web-console` client draft rendering and complete Model reparse equality | all 22 Plexus client heads, actual and masked settings in order within shared and use-specific blocks, pool bounds, optional request limits and resource pins and WebSocket signaling, v36 | 128 | 1024 bytes |
| `console-codec-drafts` | `nervix-web-console` complete codec draft Model and canonical head equality | every family and format with exact references, resource pins, directed programs and ordered encoding rules, v27 | 128 | 1024 bytes |
| `console-emitter-drafts` | `nervix-web-console` complete emitter draft, Model and canonical Plexus equality | all 22 entities, every publication and body shape, declared lost in-flight actions, ordered mappings and dependencies, exact locators and size units, typed out-of-contract batch refusals, v34 | 128 | 4096 bytes |
| `console-endpoint-drafts` | `nervix-web-console` complete draft, Model and canonical Plexus equality | both endpoint kinds, optional WebSockets signaling, typed names, named rooted paths and `IF NOT EXISTS`, v27 | 128 | 1024 bytes |
| `console-processor-drafts` | `nervix-web-console` complete processor draft, Model and canonical Plexus equality | junctions, deduplicators, reorderers, window processors, correlators, reingestors, generators, inferencers and WASM processors with ordered inputs, predicates, collection, node parametrizations, named deduplication and ordering key schemas, inheritance, ordered assignments, exact `MAX TIME` text, `WIDTH` and `STEP` bounds, `MAX STATE SIZE`, both correlator sides, `CORRELATE WHERE`, match and timeout policies, a generator's materialized relay and `EACH`, requested resource versions and exact files, ordered `INPUTS` tensors with every axis, each filled by an expression or reading one state field whole, the `STATE SCHEMA` with each field's `INITIALIZE` value and `SAVE` output in written order and the one tensor its binding and `SAVE` output declare, ordered `OUTPUT SCHEMA` tensors with every axis, `MAX FUEL`, `MAX MEMORY`, `MAX TABLE ELEMENTS`, rejected-state and global error policies, dependencies and complete routes with their ordered error arms, v35 | 128 | 4096 bytes |
| `console-placement-drafts` | `nervix-web-console` complete placement draft, Model and canonical Plexus equality | domain-wide and corridor scopes, both member sides in their written order, every colocation policy, node rules for `FOR` members or `DOMAIN WIDE` with `REQUIRE NODES WHERE`, `PREFER NODES WHERE` and `ANY NODE` and their selectors, optional `RANK` and `IF NOT EXISTS`, v22 | 256 | 1024 bytes |
| `console-parametrizer-drafts` | `nervix-web-console` complete parametrizer draft, Model and canonical Plexus equality, and the refusal of a declared count above `MAX BRANCHES` | every partition declaration kind across the full count range, an unread count beside an inherited declaration, typed names, every duration unit, `MAX BRANCHES` above and below the declared count and `IF NOT EXISTS`, v1 | 256 | 1024 bytes |
| `domain-stop-wire` | `nervix-interconnect` complete stop drain question and node view equality and stop report question and answer equality through the drain exchange's duplex codec | every drain step, pending and answered views with entries of every wait kind for an entity or the whole domain, every report answer with cuts of every kind, every failed answer, zero/full-width counts, obligations, motion and start versions, v4 | 256 | 1024 bytes |
| `entity-drop-report-wire` | `nervix-interconnect` complete drop report question and answer equality as drain exchange frames through the exchange's class limit | zero/full-width/generated start and end revisions, unknown and empty answers, discarded work counts and relay message spans, every refusal, v5 | 256 | 1024 bytes |
| `backup-capture-wire` | `nervix-interconnect` complete capture/inventory request and response equality, cut drain question and answer equality as drain exchange frames, and fetch request equality through each declared class limit | every cut drain step, reading and answer counter, every success/refusal, empty and ordered inventories of all fourteen kinds, zero/full-width lengths and counters, arbitrary digests and bounded Unicode paths, v6 | 256 | 1024 bytes |
| `backup-capture-wire-malformed` | `nervix-interconnect` typed decode refusal or complete stable re-encoding, with management/bulk reservations released | truncated, bit-flipped, overwritten and arbitrary capture/inventory request and response bytes, cut drain exchange question and answer bytes and fetch request bytes, v6 | 256 | 1024 bytes |
| `backup-section-mapping` | `nervix-server` total and injective capture-kind/archive-content mapping and distinct validated archive paths | all fourteen section kinds over generated identities, group ordinals and parametrized/unparametrized fingerprints, v5 | 256 | 128 bytes |
| `partition-transition-wire` | `nervix-interconnect` complete partition claim request and answer equality through the commands class's production wire codec | both claim steps, catalog cursors, holdings requests, released rows and branches with checkpoints, catalog pages of up to three keys with their fields and an open or closed cursor, holdings answers with each unit's four counts and a refusal, v3 | 256 | 256 bytes |
| `branch-ownership-wire` | `nervix-interconnect` complete branch ownership request and answer equality through the production wire codec | both place modes, withdrawal, all four activity sources, follower progress, all four decision kinds, table replacement and its reserved Commands page query, every answer and a refusal, v2 | 256 | 256 bytes |
| `dataflow-node-status-wire` | `nervix-interconnect` complete dataflow node status answer equality through the production typed-request payload codec under the management class's payload limit | every status word with arbitrary detail, transient error, misconfiguration flag, reconnect backoff and wait, time left before giving up, and honoured back-off hint, each present or absent, v2 | 128 | 256 bytes |
| `runtime-error-event-wire` | `nervix-interconnect` complete runtime error event equality through the control envelope's production wire codec under the management class's control body limit | arbitrary event text, the event without an error, and an event of every error class reported by a node of every model kind, v2 | 128 | 512 bytes |
| `restore-installation-wire` | `nervix-interconnect` complete installation request and success/refusal wire equality through the bulk class limit | all actions, authority, all nine runtime state kinds parametrized and unparametrized, zero/full-width lengths, arbitrary digests, payload and inventory, v6 | 256 | 128 bytes |
| `restore-installation-storage` | `nervix-server` complete staged checkpoint and publication record equality | authority, placement, revision, payload and inventory, v3 | 256 | 128 bytes |
| `restore-staging-kept-measurement` | `nervix-server` the measurement of unpublished restore staging a store kept equals one read afresh from every staged entry, after every step | histories of up to ten steps over two domains, two entities and three generations: staging of up to two whole chunks and a partial one that completes, fails its digest or is cut short, retried staging, sweeps that retain or reclaim, publication and reopening, v5 | 96 | 96 bytes |
| `node-records` | `nervix-consensus` complete committed node record equality through the production canonical storage codec, with its announcement requests and publication outcomes | unknown or positive CPU/memory measurements, the measured database volume, full-width receive bounds, transport/DNS/database/consensus policy, runtime, planned and fatal shutdown, operational, trace export, web console pacing, engine/connector host and membership capacities, CPU permits of every semaphore, complete listener limits, the capacity claim through validated JSON, typed identities, the loaded ONNX Runtime version, other property-detection outcomes and tags at their key, value and count bounds, v56 | 128 | 2048 bytes |
| `node-losses` | `nervix-consensus` complete equality of a verdict that a recorded run is lost, the commands that record and withdraw one, and every refusal of one, through the production canonical storage codec | typed identities across the whole name rule, full-width incarnations and terms, times over the whole range, every refusal, v5 | 256 | 512 bytes |
| `cluster-identity-record-rkyv` | `nervix-consensus` complete identity equality through validated rkyv and JSON codecs | version-4 UUIDs, full-width nonzero generations and timestamps, three distinct ML-DSA-65 test keys, every retired/pending presence combination and all private/public/key-id fields, the ever-activated fact, operation UUIDs, target generations and optional exact signed rotation requests, v6 | 256 | 128 bytes |
| `licensing-record-rkyv` | `nervix-consensus` complete licensing equality through rkyv and JSON, plus complete transition encoder equality | Free, Activated and Released modes, signed bytes, referenced conditions revisions, original release identity and signer, prepared requests, pending and acknowledged quota and capability grants with offline bounds, confirmation and complete trust documents, v21 | 128 | 512 bytes |
| `consensus-state-records` | `nervix-consensus` complete recovered state equality through the state writer, a real keyspace and recovery, for a first revision and a second stored as changes | every record family, including the continuation secret under any generation, each domain's Models with their parametrizer partition epochs and the record of each of its units, with replaced and removed records, every transaction, outcome and command execution state, stopping and stopped domain records with their requests, endings and reports, the accepted statements and the runtime publication revisions and targets a finished transaction keeps, names across the whole name rule and boundary counts and times, domain, resource and user label maps, a `START` execution before and after it records its start revision, a transaction request's refusal of a queued `START` or `STOP`, activation executions with a committed outcome, command results that keep a drop report or a stop report, verdicts that the run of a node record is lost, and the MQTT session retirements each domain's ingestor instances owe, v160 | 128 | 65536 bytes |
| `consensus-state-corruption` | `nervix-consensus` typed `InvalidState` recovery failure or a canonical state its readers can rely on | flipped, truncated, extended, rekeyed, copied, unknown and missing records of a stored revision, drawn from bytes of their own, named label owners and catalog entries, verdicts without the record of their run, v160 | 256 | 65600 bytes |
| `consensus-raft-records` | `nervix-consensus` complete Raft record equality through the storage codec, and keys that name their position or section | votes, log positions, entries of every command, the continuation secret's installation and rotation included, the changes of a domain's schedule with what they read and write, the stop request, withdrawal, ending and report commands, the commands that record and withdraw a lost run, a `START` command's domain start and the leadership a planned move's schedule change or transaction step carries included, current state metadata, snapshot manifests and sections, reference-only license activation commands, the payment of an MQTT session retirement with its payer and the refusal of a payer that does not run the instance, resource and administrative label effects, command results with their drop and stop reports, v161 | 256 | 4096 bytes |
| `consensus-raft-records-malformed` | `nervix-consensus` typed storage failure or a value that stores back to the same record | arbitrary bytes as every Raft record, log key and section key, current typed label effect shapes, v139 | 256 | 4096 bytes |
| `registry-model-run-order` | `nervix-server` transaction planning gives every order of a model run the verdict an independent model of its result calls for, and accepted orders the same Models, drops, quiesce level and planned impact | up to seven creates, drops and alterations of four relays, four junctions and one placement over a loop-free base domain, two reorderings each, v2 | 256 | 128 bytes |
| `registry-stored-models` | `nervix-server` complete Model equality through listing and keyed reads of a reopened registry, from its journal and from flushed tables | Models of every family in domains and with names across the whole name rule, v87 | 64 | 4096 bytes |
| `registry-stored-models-corruption` | `nervix-server` typed registry storage failure or Models whose own keys are exactly the stored keys | flipped, truncated, extended, recased, extended-key, copied and unknown records, v87 | 128 | 4096 bytes |
| `runtime-state-keys` | `nervix-server` exact decoded placement projection, and prefixes, index and chunk keys that reach no other placement | every state kind with schema, generation, Model kind, name, execution unit and branch key, names across the whole name rule, v38 | 256 | 2048 bytes |
| `runtime-state-keys-malformed` | `nervix-server` typed storage failure or a placement whose own key is the stored key | damaged and arbitrary keys, v38 | 256 | 2048 bytes |
| `runtime-state-chunk-keys-malformed` | `nervix-server` typed chunk, storage-format or decoding failure, or a segment set whose placement key decodes canonically and whose chunk prefix and offset respell the key | damaged and arbitrary chunk keys, v38 | 256 | 2048 bytes |
| `runtime-state-staging-namespaces` | `nervix-server` the domain each key names after its namespace, and a maintenance walk that visits every namespace once in key order without passing another's key | placement, index and chunk keys of up to three domains in the initial namespace and restored generations of any value, v36 | 64 | 4096 bytes |
| `runtime-state-staging-namespaces-malformed` | `nervix-server` typed storage-format failure at the first key whose namespace does not decode, or the namespace and domain the key's leading bytes spell exactly | damaged and arbitrary keys, v36 | 128 | 2048 bytes |
| `runtime-state-identity-records` | `nervix-server` complete handoff and forced-recovery record equality with branch values by archived bits, and key identity | transitions with checkpoints of every placement kind, v37 | 256 | 4096 bytes |
| `runtime-state-identity-records-malformed` | `nervix-server` typed decode failure or a record that stores back unchanged | arbitrary bytes as every identity record, v9 | 256 | 4096 bytes |
| `runtime-state-snapshots` | `nervix-server` Kafka offsets, applied-start generation, branch lifecycles with activity and incarnations, deduplicator keyspaces with the incarnation of their branch, bit for bit in arrival order, and branch-aggregated metrics restore every stored value through their codecs and the inline checkpoint envelope. | Kafka offsets, branch lifecycles, deduplicator keyspaces with float bits and branch-aggregated metrics, absent or present Kafka applied-start generation, v40 | 256 | 4096 bytes |
| `runtime-state-snapshots-malformed` | `nervix-server` each kind's typed decode failure or a value that stores back to the same payload | arbitrary bytes as every snapshot payload, v10 | 256 | 4096 bytes |
| `runtime-state-store-checkpoints` | `nervix-server` byte equality at the stored revision through both readers and every reader of a backup cut's listing, which lists exactly the domain's checkpoints in key order and by kind with their stored sizes, before and after the database reopens | up to three placements of one domain stored inline, as chunked streams or in a published restore generation at, beside and between the chunk boundaries, beside an unpublished generation and another domain, v38 | 64 | 4096 bytes |
| `runtime-kafka-offset-captures` | `nervix-server` bounded native checkpoint encoding and cancellable complete position/generation decoding | up to three topics of three partitions at any offset and optional applied-start generation, v7 | 256 | 2048 bytes |
| `runtime-ingestor-metric-layouts` | `nervix-server` Repeated instance layouts retain every metric series exactly once with complete original labels, counter values, timestamps, float bits, rates and histogram buckets; duplicate histories are refused. | complete current metric series with full-width origin instance IDs, arbitrary float bits and repeated one-to-five-unit layouts, v30 | 256 | 2048 bytes |
| `runtime-kafka-unit-layouts` | `nervix-server` Canonical start candidates round trip completely; repeated unit shrink and grow retain every topic position and the newest start generation, preferring the actual owner's committed progress to a pending seed and retaining seeds for units not yet initialized. | one to five units, two topics of up to twelve partitions, full-width start generations, delayed adopters, lost seed acknowledgements and repeated layouts, v3 | 256 | 512 bytes |
| `runtime-kafka-offset-transfer-headers` | `nervix-server` exact revision, digest and payload from a checkpoint stream cut at every position and into generated chunks | advancing revisions beside the held and described ones, payloads of up to 128 bytes, v4 | 256 | 1024 bytes |
| `runtime-kafka-offset-transfer-headers-malformed` | `nervix-server` typed length or revision refusal, or the revision and digest the header spells, with exactly the bytes behind the header forwarded at every split | arbitrary streams, half of them shorter than the header, with revisions beside the one they spell, v3 | 256 | 1024 bytes |
| `runtime-window-collection` | `nervix-server` complete required vector collections and full fixed-array windows with FIRST/LAST endpoints equal an independent watermark/admission-ordered deque; partial fixed windows retain their rows without emission | up to 32 admit/step/restore operations over at most 264 I64 rows, mixed watermarks and shared argument batches, fixed widths 1–8, v3 | 128 | 512 bytes |
| `runtime-window-totals` | `nervix-server` two `SUM` calls of one argument with different chosen result types share one structure and equal the exact total of the retained values, bit for bit and rounded once for a float, or fail with `SumOverflow` naming a type the total does not fit; an `F32` `AVG` equals the lockstep `F64` average rounded to the closest `F32`, or fails with `StatisticOverflow` exactly where that rounding is not finite | up to 32 admit/step/restore operations over at most 128 optional rows of every integer and floating-point argument type, integers near zero and near either end of the type, floats as `I16` units scaled by 2^0, 2^30, 2^80, 2^110, 2^200 or 2^230, v1 | 128 | 1024 bytes |
| `runtime-window-result-failures` | `nervix-server` width-two, step-one window retains the last admitted row and matches independent pair sums and integer division across failed and successful results | up to 32 readings, including zero divisors, valid ratios and missing reads that give a null sum, v1 | 128 | 32 bytes |
| `runtime-window-snapshots` | `nervix-server` complete sealed window equality, nothing for another branch lifetime, and the sealed lifetime read from the header alone | empty or up to 192 rows, concrete multi-type or absent branch keys, boundary sequences, required string or nested `VEC<ARRAY<STRING, 2>>` arguments, including empty vectors, bounded by zero or 2049 payload bytes and up to 96 delayed removals, final or running copies with a generated publication instant; generated 4–16 KiB column limits include IPC framing and split columns independently of the 1–32 KiB identity/typed limits, v13 | 128 | 2048 bytes |
| `runtime-window-snapshots-malformed` | `nervix-server` typed window snapshot failure or a window that seals back to the same bytes | sealed windows damaged once and arbitrary bytes behind the magic, v34 | 256 | 4096 bytes |
| `runtime-window-sealed-checkpoints` | `nervix-server` a window sealed in quota-owned pieces byte-identical to its resident encoding and restored completely | empty or up to 192 rows with bit-exact branch keys or unparametrized execution, boundary sequences, required string or nested `VEC<ARRAY<STRING, 2>>` arguments, including empty vectors, bounded by zero or 2049 payload bytes and up to 96 delayed removals under generated 4–16 KiB column and 1–32 KiB identity/typed limits, v12 | 64 | 2048 bytes |
| `runtime-arrow-bodies` | `nervix-server` relay body and sealed snapshot section Arrow IPC equality: exact schema, values, nulls and float bits; several sections refused by the one-section decoders and concatenated by the schema-free one | every field type, decimals of both widths included, with nulls, nested lists, masked list elements, empty and sliced views and boundary values, v34 | 128 | 2048 bytes |
| `runtime-arrow-bodies-malformed` | `nervix-server` typed refusal of a misframed or undecodable Arrow body, or a batch of the expected schema that encodes and decodes back to itself, without allocating from a declared length | relay bodies and sealed sections truncated, flipped, overwritten, shifted or trailed, and arbitrary bytes, v34 | 256 | 2048 bytes |
| `resource-store-layout` | `nervix-server` complete manifest and archive read-back for every installed version, with explicit absence after deletion | names across the whole name rule and those spelled like the store's own directories, staging cleanup and removal of another version, v31 | 64 | 512 bytes |
| `client-producer-batches` | `nervix-server` producer batch equality from the client library's stream to the node's batch, with exact row and byte limits | every field type with nulls, nested lists and sliced views, v33 | 128 | 2048 bytes |
| `client-producer-batches-malformed` | `nervix-server` refusal with a batch defect or a batch within the ingestor's schema and row limit | damaged producer streams and arbitrary bytes, v33 | 256 | 2048 bytes |
| `codec-schemaful-rows` | `nervix-server` `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` row round-trip equality through one group builder | registry-accepted codecs over each format's value domain, including CBOR native bytes and non-finite floats, explicit text encodings of scalar and list fields, `DURATION` values under `ISO8601` and `NANOS`, AVRO items at every array depth and shuffled wire field order, v34 | 256 | 4096 bytes |
| `codec-schemaful-payload-groups` | `nervix-server` each payload decodes in a group exactly as alone; refusals are typed | codec payloads interleaved with damaged bytes, tagged items, non-text and repeated map keys, swapped values and changed keys in JSON and CBOR value models, v34 | 256 | 4096 bytes |
| `codec-json-non-finite-floats` | `nervix-server` the JSON projection of non-finite floats: optional top-level fields read back as nulls, required fields and list elements refuse the payload | `WIRE JSON` codecs over every float bit pattern and field type, v34 | 256 | 4096 bytes |
| `codec-duration-rules` | `nervix-server` every `DURATION` rule through `WIRE JSON`, `WIRE CBOR` and `WIRE AVRO` as its form writes it: exact without a rounding word, a whole unit less than one unit away under one, typed refusals of the row or payload | each rule, rounding word and wire type it binds, scalar and list fields, nulls and sliced batches, durations where the rules' outcomes differ, v1 | 256 | 2048 bytes |
| `payload-decoding-arriving-chunks` | `nervix-server` a JAQ `JSON` or `CBOR` payload decoded as it arrives, in arbitrary chunks with the sender pausing after some, appends exactly the messages decoding it whole appends and ends with the same refusal at the same position, under the same value limit | `{"user_id":…}` values with padding, space between JSON values and malformed JSON values, cut into chunks of 1 to 24 bytes, under limits of 24 to 87 bytes, v1 | 256 | 1024 bytes |
| `codec-transforming-numbers` | `nervix-server` number equality through the JAQ-native `JSON`, `YAML`, `TOML` and `CBOR` codecs and a protobuf codec with unchanged programs: `F64` and `F32` bits, alone and in lists, and `I64` values; a protobuf singular zero reads back positive | generated batches of one schema of numbers over every finite float bit pattern, v4 | 256 | 1024 bytes |
| `jaq-native-numbers` | `nervix-jaq` number equality through the identity program and each numeric native format's writer and reader: float bits, integer value and signedness | finite floats of any bit pattern, boundary floats and 64-bit integers, `TOML` within its signed range, v1 | 256 | 256 bytes |
| `jaq-piece-value-boundaries` | `nervix-jaq` piece reading against jaq's own slice reader over the whole payload: the same values in order, none read as malformed; the space skipped before a value holds only JSON whitespace and leaves the same values | JSON of jaq's whole dialect and CBOR sequences cut at arbitrary points, every piece starting where the one before it stopped, v1 | 256 | 512 bytes |
| `jaq-piece-malformed-bytes` | `nervix-jaq` piece reading of arbitrary bytes against jaq's own slice reader over the whole bytes: the same values before the first failure, and the failure exactly when it fails | arbitrary bytes as JSON or CBOR cut at arbitrary points, v1 | 256 | 256 bytes |
| `remote-relay-rows` | `nervix-server` routed relay batch equality from the sender's payload to the receiver's rows, branch key bits, partition seed and unit, and watermarks | every field type, present and absent branch keys of relays of one through four partitions, common and scoped consumers, original message positions and per-row registrations, v38 | 128 | 2048 bytes |
| `remote-relay-rows-malformed` | `nervix-server` the first payload defect in the receiver's check order | routed payloads with original message positions and foreign bodies, miscounted watermarks and registrations or invalid branch keys from the common/scoped consumer domain, v38 | 128 | 2048 bytes |
| `relay-wire-messages` | `nervix-interconnect` relay grant, reply, admission, acknowledgement and connection binding equality through the bounded codec | every message variant, the relay unit a payload names, branch key values with any float bits and decimal digits, original routed message positions, per-row metadata, captured acknowledgement timing and typed unopened-channel refusal, v45 | 256 | 2048 bytes |
| `bulk-request-envelope-wire` | `nervix-interconnect` complete Bulk stream request envelope equality and input/output charge lifetimes through the production encoder and wire decoder | bounded opaque payload bytes, including empty input and writer growth, v19 | 64 | 4096 bytes |
| `receive-admission-outcomes-wire` | `nervix-interconnect` typed decoder-report projection, stream status and complete response-envelope equality through the production encoder and decoder, with all charges released | every traffic class, memory/execution refusal variant and changed producer precondition, boundary byte fields, v4 | 64 | 64 bytes |
| `relay-wire-messages-malformed` | `nervix-interconnect` typed decode failure or a message that encodes and decodes back to itself, with every allocation of the decoder freed | damaged encodings of every message, including grants with original routed message positions, and arbitrary bytes, v45 | 256 | 2048 bytes |
| `client-producer-link-frames` | `nervix-server` complete equality of every client producer link frame through the bounded duplex codec of its stream, with nothing left charged | the opening message, every serving-node frame and every owning-node answer, with each opening session's typed user identity and complete sender heartbeat, schemas of any field type, limits and counts at their ends, credit requests with their answers, opaque batch bytes with the credit they use, every refusal, outcome, admission state and end reason, v36 | 256 | 2048 bytes |
| `client-producer-link-frames-malformed` | `nervix-server` typed decode failure, never an admission or execution refusal, or a frame that encodes and decodes back to itself | damaged encodings of every link frame, frames read as another direction's type and arbitrary bytes, v36 | 256 | 2048 bytes |
| `client-consumer-stream-frames` | `nervix-server` complete equality of every client consumer stream frame through the bounded duplex codec of its stream, with nothing left charged | the opening message, complete sender heartbeat, announced largest chunk from one byte to the most a chunk carries, every serving-node frame and every owning-node answer, with schemas of any field type, policy durations from zero to the longest, every answer, refusal and settlement outcome, delivery headers across their ranges with and without a branch fingerprint, and chunks from empty to the largest one sent, v37 | 256 | 2048 bytes |
| `client-consumer-stream-frames-malformed` | `nervix-server` typed decode failure, never an admission or execution refusal, or a frame that encodes and decodes back to itself | damaged encodings of every stream frame, frames read as another direction's type and arbitrary bytes, v37 | 256 | 2048 bytes |
| `client-emitter-deliveries` | `nervix-server` client emitter delivery equality from the emitter's Arrow IPC stream to the client library's batch: the Arrow schema of exactly the declared fields, every delivered row in order, values, nulls and float bits; refusal under another row count or other fields | every field type with nulls, nested lists and sliced views, deliveries of adjacent and scattered rows, v33 | 128 | 2048 bytes |
| `wasm-generated-pools` | `nervix-server` generated column pool equality from a WASM guest's Arrow IPC stream to the node's batch: unnamed fields, types, nullability, values, nulls and float bits | every field type with nulls, nested lists and sliced views, streams ended by the marker or closed, v33 | 128 | 2048 bytes |
| `wasm-generated-pools-malformed` | `nervix-server` a typed generated-IPC or batch-count defect, or one batch of unnamed columns that writes and decodes back to itself | truncated, flipped, overwritten, shifted, trailing and arbitrary pools, v33 | 256 | 2048 bytes |
| `simd-checked-lanes` | `nervix-simd-kernels` checked integer arithmetic equals scalar overflowing arithmetic at every SIMD level | all integer widths, runs and shared operands, v1 | 256 | 128 bytes |
| `simd-constant-division` | `nervix-simd-kernels` constant quotients and remainders equal checked operations at every SIMD level | all integer widths, divisors, scalar fallback and tails, with full-range signed overflow, v1 | 256 | 128 bytes |
| `deadlock-evidence` | `nervix-deadlock` complete evidence encode/decode equality | every finding and review variant, complete shared-reader cycles, cycles up to the thread bound with omitted threads, texts cut inside multi-byte characters, absent context and extreme identities and times, v4 | 256 | 4096 bytes |
| `deadlock-evidence-malformed` | `nervix-deadlock` arbitrary bytes, bare or behind a valid evidence header, fail typed or decode within every bound to evidence that encodes back to itself | arbitrary bytes, v3 | 256 | 1024 bytes |
| `deadlock-evidence-bounds` | `nervix-deadlock` a valid encoding that breaks one bound is refused as out of bounds | one broken bound of findings, cycle threads, omitted threads, identities, lost findings or kept texts, v3 | 256 | 1024 bytes |
| `deadlock-evidence-summary` | `nervix-deadlock` the summary a qualification prints counts each finding once by kind, keeps repeated deliveries apart from lost findings, agrees with qualification, and names every count once | every finding variant in every scope, reviewed and unreviewed cycles, extreme repetition and loss counts, v3 | 256 | 4096 bytes |
| `task-status-transitions` | `nervix-server` task status publishes the complete healthy or failed status with its honoured back-off hint, preserving retry on error-only changes | 64 transition bytes over current status, retry and back-off hint values, v3 | 256 | 64 bytes |
| `entity-freeze-transitions` | `nervix-server` freeze publications contain exactly the coordination owners whose holds remain active | 64 insert/remove bytes over eight coordination identities, v1 | 256 | 64 bytes |
| `correlator-arrivals` | `nervix-server` correlator arrivals against a reference of both sides' waiting records: a matched arrival pairs with its earliest or latest match and acknowledges the others, an unmatched one waits, and one whose comparison could not be computed fails alone while every waiting record stays in order and unanswered | bounded arrival sequences on both sides under both match policies, with comparisons that match any subset, match nothing, fail for the record's data or fail inside Nervix, v1 | 256 | 256 bytes |
| `replica-progress` | `nervix-checkpoint-replication` replica reports, offers and announcer steps against the monotonic quorum contract: each replica's progress is the highest revision it reported, a count of replicas holding a revision never falls, an offered revision keeps exactly one announcer while a replica that takes offers lacks it and was not offered it, each such replica is offered each revision once, a replica that said it is not ready is offered nothing until a newer switch says it is ready, and one that says so is offered the newest revision | bounded report, offer, step, cancel, retire and readiness switch sequences over four replicas, two runs of each and sixteen revisions, v2 | 256 | 256 bytes |
| `replica-catch-up` | `nervix-server` an owner's catalog of branch checkpoints and a replica's catch-up rounds against convergence: whatever catalog reads and branch fetches fail and however announcements are lost, repeated or reordered, the replica holds every branch its lifecycle names at the owner's revision once reads and fetches succeed, never records holding what its storage does not, and every listing reaches it through its wire form and encoding unchanged | bounded start, publish, stop, catalog replacement, naming, eviction, lifecycle, announcement and round sequences over four branches, unparametrized work included, v1 | 256 | 256 bytes |
| `typed-report` | `nervix-lint-report` complete compiler-report serialization equality | empty and populated findings, arguments, audit candidates and timer sites, all current audit patterns and timer dispositions, escaped Unicode text, full-width spans and counts, expansions and completion metadata, v4 | 256 | 32 bytes |
| `typed-source-contract` | `nervix-lint-report` complete source-contract parsing equality | bounded current execution-contract annotations, v1 | 256 | 32 bytes |
| `typed-runner-lease` | `nervix-ratchet` complete admission-lease JSON equality | current nullable positions, process IDs, memory bounds, paths and Unicode, v1 | 256 | 32 bytes |
| `typed-runner-policy` | `nervix-ratchet` complete wrapper-policy JSON equality | keyed reservations through the shared list representation, directory and wait/threshold bounds, v1 | 256 | 32 bytes |
| `typed-runner-compilation` | `nervix-ratchet` complete compilation-record JSON equality | exit/signal endings, arguments, source, admission, measured memory/time and OOM counts, v1 | 256 | 32 bytes |
| `typed-runner-completion` | `nervix-ratchet` complete completion-evidence JSON equality | configuration, required targets, reports with timer sites, file digests, build/log paths, cache namespace and measurements, v2 | 256 | 32 bytes |
| `typed-runner-identity` | `nervix-ratchet` complete identity-payload JSON equality | worktree/compiler/binary/source/configuration/environment inputs with Unicode, v1 | 256 | 32 bytes |
| `typed-runner-matrix` | `nervix-ratchet` complete matrix-report JSON equality | ordered configuration evidence, source/run identity, findings, timer sites and diagnostic/completeness flags, v2 | 256 | 32 bytes |
| `typed-gate-baseline` | `nervix-ratchet` structural baseline file round trip | every declared count with independently generated bounded values and the pinned branch and timer identities, v2 | 256 | 32 bytes |
| `typed-gate-product-graph` | `nervix-ratchet` exact depth-prefixed release-tree edges, the features each package keeps in every tree, and malformed-depth refusal | up to two trees of twelve generated package edges each with bounded nesting and up to two of three features per package and tree, repeated lines included, v2 | 256 | 32 bytes |
| `typed-audit-report` | `nervix-ratchet audit` complete report equality, deterministic JSON and Markdown | all eight patterns, five suggestions, nullable contexts, spans/origins, rules, rewrites and summaries with Unicode, v1 | 256 | 32 bytes |
| `typed-site-union` | `nervix-lint-report` authored-site deduplication preserves every configuration | repeated ordinary/modeled findings over bounded current sites, with complete current reports, v3 | 256 | 32 bytes |
| `typed-source-syntax` | `nervix-lint-report` exact cast/field counts and complete source/site representation equality | bounded inactive Rust casts, testing-gated tuple fields, raw identifiers and Unicode comments with exact locations, v1 | 256 | 32 bytes |
| `typed-non-aws-lc-crypto` | `nervix-lint-report` complete authored cryptography site equality and source/site JSON round trips | bounded crate imports and renames, provider and entropy paths inside and outside the boundary, inactive, macro and tracing-argument source, nonempty BLAKE3 purposes and empty-purpose controls, look-alike paths and test exclusions with exact locations, v2 | 256 | 32 bytes |
| `expiry-map-operations` | `nervix-expiry-map` operation sequences against an `IndexMap` reference: iteration order, lengths, oldest entry, lookups, renewal, shared key allocations and one drop per value | up to 480 weighted insert, shared insert, keyed and oldest removal, lookup, renewal, shared-key copy and clear steps over 96 keys, v2 | 256 | 1024 bytes |
| `relay-channel-operations` | Standalone weighted channel against a FIFO admission and broadcast reference: send results, read order, exact charge, retained content and each reader's position after restoration | up to 64 sends, polls, cancellations, reads, membership changes, resizes, closes and round trips with up to four reader identities, v1 | 128 | 192 bytes |
| `authentication-quota-clock` | `nervix-server` authentication bucket reanchoring against a persistent governor limiter: every decision, exact wait and complete theoretical arrival mark | rates 1–256 and up to 511 monotonic steps with repeated instants, nanosecond/refill boundaries and week-long idle advances, v1 | 256 | 512 bytes |
| `rate-limit-quota-bounds` | `nervix-rate-limit` quota construction and replenishment against a wide-integer oracle | raw and bounded count, nanosecond period and burst, including zero, maximum burst and horizon overflow, v1 | 256 | 32 bytes |
| `rate-limit-capacity` | `nervix-rate-limit` the unit capacity a read budget asks for agrees with admission at the same instant and with the instant it names | up to three direct clauses of bounded count, nanosecond period and burst, with forward clock steps and waits taken at their named instants, v1 | 256 | 64 bytes |
| `rate-limit-utc-generations` | `nervix-rate-limit` complete allowance generations through injected UTC conversion | optional direct debt and three ordered keys with independent fingerprints, debts, ages and ordinals at bounded nanosecond UTC anchors, v1 | 256 | 64 bytes |
| `vm-decimal-rounding-floats` | `nervix-vm` `round(value, digits)` over `F64` and `F32` columns against the exact decimal expansion, the identity on values holding no more digits, symmetry about zero and lane null and failure classification | any bit pattern, values rounded within their own digits, decimal-looking values and exact binary ties, counts near, within and beyond the bound, v1 | 256 | 1024 bytes |
| `vm-decimal-rounding-integers` | `nervix-vm` integer rounding against a 128-bit reference, overflow failures, lane nulls and digit columns of every integer type clamped to the bound | every integer width, values anywhere and beside both limits, counts near, within and beyond the bound, v1 | 256 | 1024 bytes |
| `vm-duration-addition` | `nervix-vm` `DURATION + DURATION` and `DATETIME + DURATION`, which `DURATION + DATETIME` also runs, against a 128-bit reference sum, with failed lanes exactly where the sum leaves 64 bits and null lanes kept | columns of nanoseconds anywhere, beside both limits and near zero, with null lanes, a shared scalar on either side and up to three sliced leading lanes, v1 | 256 | 1024 bytes |
| `vm-duration-subtraction` | `nervix-vm` `DURATION - DURATION`, `DATETIME - DURATION` and `DATETIME - DATETIME` against a 128-bit reference difference, with failed lanes exactly where the difference leaves 64 bits and null lanes kept | columns of nanoseconds anywhere, beside both limits and near zero, with null lanes, a shared scalar on either side and up to three sliced leading lanes, v1 | 256 | 1024 bytes |
| `vm-duration-negation` | `nervix-vm` `-DURATION` against the 128-bit negation, failing only for the shortest duration, with null lanes kept | sliced columns of nanoseconds anywhere, beside both limits and near zero, with null lanes, v1 | 256 | 1024 bytes |
| `vm-duration-floor` | `nervix-vm` `duration_floor` against a 128-bit floor division and the folding contract's equal count | sliced duration columns anywhere, beside both limits and near zero, with null lanes, under every unit from a nanosecond to a day, v1 | 256 | 1024 bytes |
| `vm-duration-ceil` | `nervix-vm` `duration_ceil` against a 128-bit ceiling division and the folding contract's equal count | sliced duration columns anywhere, beside both limits and near zero, with null lanes, under every unit from a nanosecond to a day, v1 | 256 | 1024 bytes |
| `vm-duration-round` | `nervix-vm` `duration_round` against a 128-bit rounding with halves away from zero and the folding contract's equal count | sliced duration columns anywhere, beside both limits and near zero, with null lanes, under every unit from a nanosecond to a day, v1 | 256 | 1024 bytes |
| `vm-to-duration` | `nervix-vm` `to_duration` against the exact 128-bit product, with failed lanes exactly where it leaves 64 bits and null lanes kept | sliced count columns of every integer width reaching both of its limits, with null lanes, under every unit from a nanosecond to a day, v1 | 256 | 1024 bytes |
| `vm-null-equality` | `nervix-vm` every Boolean from equality, inequality, their `DISTINCT` spellings and membership against a scalar reference, with no row errors | 73 pairs of optional `F64` values in differently sliced columns, scalar operands on either side, arbitrary float bits, NaN and signed zero, v1 | 128 | 2048 bytes |
| `vm-list-shapes` | `nervix-vm` reshape/flatten order, reshape-back identity, transpose-twice identity and one transpose against an independent outer-axis reference, with complete logical float bits and container validity | three axes of 1–4 elements, 0–4 rows, null containers and arbitrary F64 bits including signed zero and NaNs, v1 | 128 | 512 bytes |
| `vm-conversion-integers` | `nervix-vm` `CAST` of every integer type to every numeric type, `BOOL` and `DATETIME` against a 128-bit reference: the same integer where the target holds it, the closest float an independent reader finds for its digits, 0 and 1 alone as `BOOL`, and a failure naming a number that does not fit exactly where the target cannot hold it, with null lanes kept | columns of the eight integer types with values anywhere, beside every type's limits and small, with null lanes, v1 | 256 | 1024 bytes |
| `vm-conversion-floats` | `nervix-vm` `CAST` of `F64` and `F32` to every numeric type, `BOOL` and `DATETIME` against an exact reference: a whole value inside an integer target's range as that integer, a fraction as a failure naming a fraction, the closest `F32` an independent reader finds for the exact decimal expansion unless it is an infinity or zero for a finite or nonzero value, and every other value as a number that does not fit | any `F64` and `F32` bit pattern, values a few units from every integer limit, and small numbers with fractions, with null lanes, v1 | 256 | 1024 bytes |
| `vm-conversion-integer-text` | `nervix-vm` `PARSE` of integer text into every integer type against a digit-by-digit reader and an independent pattern of the accepted text: the value where the type holds it, `-0` as zero for an unsigned type, a number that does not fit for any other sign and digits | an optional sign and up to 48 digits with leading zeros, v1 | 256 | 512 bytes |
| `vm-conversion-float-text` | `nervix-vm` `PARSE` of decimal text into `F64` and `F32` against `lexical-core` and an independent pattern of the accepted text: the closest value bit for bit, and a number that does not fit where that value is an infinity or a zero the text does not write | an optional sign, up to 48 integer and fraction digits, an optional point and an exponent below 500 of either sign, v1 | 256 | 512 bytes |
| `vm-conversion-boolean-instant-text` | `nervix-vm` `PARSE` of `BOOL` text against a lowercase comparison and of RFC 3339 text against the count of nanoseconds computed from its parts: a day its month does not have is unreadable and an instant outside the signed 64-bit count does not fit | `true` and `false` in every letter case and other short text; years 0 to 9999, every month, days 1 to 31, fractions of up to nine digits, `T` or a space, `Z` or an offset, v1 | 256 | 256 bytes |
| `vm-conversion-malformed-text` | `nervix-vm` text that an independent pattern does not recognize as a reader's written form reads as nothing for every integer type, `F64`, `F32`, `BOOL` and `DATETIME` | a valid number, instant or `true` with a leading or trailing space, an inserted comma, underscore, letter, line break, quote or thin space, a doubled text or an empty one, v1 | 256 | 512 bytes |
| `vm-conversion-written-text` | `nervix-vm` every number, `BOOL` and `DATETIME` written as `STRING` reads back as exactly the same value, bit for bit for a float and NaN for NaN | values of every integer type anywhere and beside their limits, any `F64` and `F32` bit pattern, both `BOOL` values and any instant, v1 | 256 | 64 bytes |
| `vm-conversion-withheld-values` | `nervix-vm` a failed conversion's reason without its value is exactly the fixed text naming the operation, the failure and the type, and differs from the reason with its value | any short text read as every numeric type, `BOOL` and `DATETIME`, any integer, float and instant cast to them, v1 | 256 | 256 bytes |
| `vm-list-conversions` | `nervix-vm` list conversions under `CAST`, `TRY_CAST`, `PARSE` and `TRY_PARSE` against the scalar conversion of each row's elements, bit for bit, with one failure per failed row under the failing forms, the first failing element's reason as a list element, null rows kept null, no added null element and valid Arrow results | `VEC` and `ARRAY` columns of ten element pairs, fixed, ragged, empty and sliced, with null rows hiding elements or null elements, v2 | 256 | 1024 bytes |
| `vm-list-conversion-lengths` | `nervix-vm` `VEC` to `ARRAY` conversions: a row of the `ARRAY`'s length converts, and any other length nulls its row with a typed mismatch naming both lengths under the failing forms | ragged, empty, sliced and null `VEC<I64>` rows converted to an `ARRAY` of one to four `I64` or `F64` elements, v1 | 256 | 1024 bytes |
| `vm-list-integer-sums` | `nervix-vm` `sum` of integer lists in every integer result type against the exact integer sum, or an `overflow` row error | every pair of the eight integer element and result types, values near zero and within an `I16` of either end of the element range, null and empty lists, v1 | 256 | 2048 bytes |
| `vm-list-float-sums` | `nervix-vm` `sum` of floating-point lists across `F32` and `F64` equal by bits to the closest result value of the exact sum, or an `invalid_argument` row error | `I16` integers scaled by 2^-2, 2^30 or 2^200, null and empty lists, `F32` into `F64` and `F64` into `F32` and `F64`, v1 | 256 | 2048 bytes |
| `vm-list-f32-means` | `nervix-vm` an `F32` `mean` equal by bits to the `F64` mean rounded to the closest `F32`, or an `invalid_argument` row error | `I16` integers scaled by 2^-2, 2^30 or 2^200, null and empty lists, v1 | 256 | 2048 bytes |
| `vm-list-statistics` | `nervix-vm` list statistics over `F64` lists against an exact reference: variances and standard deviations within `count + 8` units of the last place of the exact integer-sum variance, medians and quantiles by bits against a full total-order sort, and first extreme positions against a scan with `nth` equal to `min` and `max` | fixed and ragged `I16`-valued lists, null containers, a slice skipping leading rows, at most one NaN, infinity or signed zero per list, percentiles 0–100 in tenths, v1 | 256 | 2048 bytes |
| `vm-list-range` | `nervix-vm` `list_range` through a compiled call against an independent reference selection: the items of every row by value and by bits, a `VEC` of the list's own item type, a null row for a null list or bound, and no failed row | `F64` items of every bit pattern and `ARRAY<I64, 2>` pairs in fixed and ragged lists, sliced to an offset, null rows hiding items, bounds as columns of every integer width with their extremes or as shared literals, v1 | 256 | 1024 bytes |
| `approx-into-rounding` | `nervix-approx-into` integer-to-float and `F64`-to-`F32` rounding against a bit-level IEEE 754 reference, and float-to-integer truncation against an exact reference | 128-bit patterns read at every width, integers and floats beside powers of two, ties and the integer limits, any `F64` and `F32`, v1 | 256 | 64 bytes |
| `approx-into-exact` | `nervix-approx-into` lossless round trips on the exact domain | integers whose significant bits fit each float's significand, every non-NaN `F32` through `F64`, v1 | 256 | 32 bytes |
| `simd-json-escapes` | `nervix-simd-kernels` JSON escape block masks and row bits at every level against the scalar class, and the first offset defect | sparse and dense buffers up to 1,100 bytes, ascending offsets not starting at zero, empty, negative, out-of-buffer and descending offsets, v1 | 256 | 4096 bytes |
| `simd-paced-admission` | `nervix-simd-kernels` packed admission bits at every level against the scalar definition | reached centers anywhere and at the timeline's ends, every period reduction, skews to beyond half a period, timestamps beside edge and interior centers, v1 | 256 | 2048 bytes |
| `simd-elapsed-histograms` | `nervix-simd-kernels` layout refusals against an integer reference, and latest instant, totals and buckets at every level against HdrHistogram | units from a nanosecond to any 32-bit count, highest units to 2^31, up to six figures, instants before, beside half units and after the reference, v1 | 256 | 4096 bytes |
| `simd-flag-packing` | `nervix-simd-kernels` packed flag words at every level against scalar shifts, appended to held words | runs of up to 600 flag bytes of any density, v1 | 256 | 2048 bytes |
| `simd-window-runs` | `nervix-simd-kernels` validity, boolean, sum, extreme, non-finite and reverse folds against scalar folds at every level; compensated sums exact for integers and within their bound of an exact sum for floats | up to 300 values read at every width and as floats, unaligned validity and boolean bitmaps, v1 | 256 | 4096 bytes |
| `simd-window-moments` | `nervix-simd-kernels` means, M2 and paired cross moments against exact addition/product references, and exact histogram placement | up to 128 finite paired values, independent sliced null masks, constant overflow-scale runs, edges and clamps, v1 | 256 | 4096 bytes |
| `columnar-json-rows` | `nervix-columnar-json` written rows against an independent rendering of their logical values, and the field, row and reason of the first refused null or duration | every supported scalar, list, fixed-size and nested list column, sliced, every null policy and number and bytes encoding, durations in every form a codec rule gives, at whole units, beside and halfway between them, at the range's ends and anywhere, v2 | 256 | 8192 bytes |
| `bounded-write-limits` | `nervix-bounded-write` whole writes within the limit, capacity within it, and the outcome classification against a reference of the rule | writes, encoder failures and writing on after a refusal under limits of 1 to 1,021 bytes, v1 | 256 | 1024 bytes |
| `connector-retry-after-valid-fields` | `nervix-connector` the one `Retry-After` reading against the wait each valid field names | delay-seconds and every HTTP-date form, past and future dates, surrounding whitespace and repeated fields, v1 | 256 | 16 bytes |
| `connector-retry-after-field-values` | `nervix-connector` an arbitrary `Retry-After` value states a hint only in a form RFC 9110 defines, and then the wait it names | arbitrary field values, repeated, v1 | 256 | 64 bytes |
| `connector-row-request-division` | `nervix-connector` row request division against the documented halving rule, both limits and the measurement bound | declared and native row and byte limits, up to 160 rows, measures that grow and shrink with a candidate, v1 | 256 | 1024 bytes |
| `connector-confirmation-window` | `nervix-connector` confirmation window outcomes, end instant and in-flight bound against a reference model of the documented window rule, so no record confirmed before the publish ends is left unresolved | `MAX` one to six, `ACK TIMEOUT` one to 40 ms, up to 24 records refused at hand-over or answered confirmed, refused or failed within, at, past or never by their deadlines, pauses between hand-overs, a driver failure and a driver that gives its records up on a failure, on a paused clock, v3 | 256 | 512 bytes |
| `kafka-destination-partitions` | `nervix-connector-kafka` production explicit-partition mapping equals a wide-integer modulo reference | full-width source ordinals and one to 65,536 destination partitions, v1 | 128 | 32 bytes |
| `kafka-driver-outcomes` | `nervix-connector-kafka` typed error names and both outcome declarations agree, including the broker code where one was received, and a code refuses the client's credentials exactly when the outcome table's authentication section declares it | sequences of declared codes and representative transient codes, v1 | 128 | 32 bytes |
| `pulsar-record-destinations` | `nervix-connector-pulsar` production message mapping preserves logical key bytes and presence; the SDK policy selects the source ordinal modulo its partition count | absent, empty, UTF-8 and binary keys of up to 64 scalars or bytes, full-width ordinals and one to 256 partitions, v1 | 128 | 128 bytes |
| `pulsar-message-times` | `nervix-connector-pulsar` A message carries exactly the Unix milliseconds that contain what its record sets, and every other record is refused naming what it set: an event time after the Unix epoch's first millisecond, a delivery time measured from the batch's execution time, the same times on every attempt, and the exact round trip of a whole-millisecond event time | Generated execution times, `TIMESTAMP` values and `DELIVER AFTER` delays near the Unix epoch, near the last timestamp and anywhere in the range, v1 | 256 | 64 bytes |
| `kafka-emitter-plan` | `nervix-server` The plan a Kafka emitter's connector opens with, read back, is what its statement declares: the client's entries in their order, the topic, `PARTITION FROM BRANCH`, and either `NO ACK` or the exact acknowledgement window and timeout | Generated Kafka emitters and client entries, `ACK SEQUENTIAL` and `ACK PARALLEL MAX` one to 2^64 - 1 with timeouts from a millisecond to 2^32 - 1 hours, v3; `ACK SEQUENTIAL` and `ACK PARALLEL MAX 1` declare the same window and read back as the first | 256 | 1024 bytes |
| `kafka-ingestor-plan` | `nervix-server` The plan a Kafka ingestor's connector opens with, read back, is what its statement declares over the partitions the cluster committed for it: the client's entries in their order, the topic, and either the consumer group with its `START AT`, who commits its positions and those partitions, or the group of the ingestor whose domain keeps its offsets | Generated Kafka topic inputs and client entries, `NO ACK`, `ACK SEQUENTIAL` and `ACK PARALLEL MAX` one to 2^64 - 1, no committed partitions, an unpartitioned topic or one to 2^32 - 1 partitions, v4 | 256 | 1024 bytes |
| `pulsar-emitter-plan` | `nervix-server` The plan a Pulsar emitter's connector opens with, read back, is what its statement declares: the client's entries in their order, the topic, `PARTITION FROM BRANCH`, and either `NO ACK` or the exact acknowledgement window and timeout | Generated Pulsar emitters and client entries, `ACK SEQUENTIAL` and `ACK PARALLEL MAX` one to 2^64 - 1 with timeouts from a millisecond to 2^32 - 1 hours, v3; `ACK SEQUENTIAL` and `ACK PARALLEL MAX 1` declare the same window and read back as the first | 256 | 1024 bytes |
| `rabbitmq-emitter-plan` | `nervix-server` Queue and exchange names, ordered client entries, and all publishing windows and acknowledgement timeouts read back exactly. A one-record parallel window and a sequential window both read back as sequential. | Both destinations, generated ordered client entries, and all supported publishing modes, v1 | 256 | 1024 bytes |
| `mqtt-emitter-publication-plan` | `nervix-server` QoS 0 carries no confirmation. QoS 1 and QoS 2 keep their kind and the exact confirmation window and timeout. | QoS 0, 1 and 2 with generated parallel and sequential windows and timeouts, v1 | 256 | 1024 bytes |
| `nats-stream-emitter-plan` | `nervix-server` The plan keeps the stream and subject names, the ordered client entries, host retry pacing and the exact PubAck window and timeout. | Generated stream and subject names, client entries and retry and PubAck settings, v1 | 256 | 1024 bytes |
| `sqs-queue-plans` | `nervix-server` The ingestor and emitter get the exact queue name and every rendered client entry in its original order. The emitter keeps both supported request shapes. | Generated standard and FIFO queue names and ordered client entries, with `SEND SINGLE` and `SEND BATCH` checked in every case, v1 | 256 | 1024 bytes |
| `iceberg-emitter-commit-plan` | `nervix-server` The connector commit policy preserves the cadence and full positive count of staged bytes, including the largest count. | Bounded positive durations and nonzero whole-byte limits up to 2^64 - 1, v1 | 256 | 1024 bytes |
| `postgres-emitter-conflict-plan` | `nervix-server` The Postgres connector plan preserves the table, both batch limits and each write policy with its ordered conflict fields. | Qualified and unqualified table names, declared batch bounds and write policies with zero to four conflict fields, v2 | 256 | 1024 bytes |
| `mongodb-emitter-conflict-plan` | `nervix-server` The MongoDB connector conflict action preserves each write policy and every conflict target in written order. | All write policies with one to four distinct target fields, v1 | 256 | 1024 bytes |
| `mysql-emitter-conflict-plan` | `nervix-server` MySQL table emitter composition preserves the full table path, each write policy and both batch limits. | One- and two-part table paths, all three write policies, both batch limits, v2 | 256 | 1024 bytes |
| `otel-emitter-plan` | `nervix-server` The plans that open OpenTelemetry logs, traces and metrics preserve the client entries, batch limits, mapped schema, column order, scope, resource literals and their floating-point bits, and the complete metric declaration. | Both protocols, optional batching and scope, column order, zero to three resource attributes with arrays nested up to two levels, and all metric kinds, v2 | 256 | 1024 bytes |
| `clickhouse-table-emitter-plan` | `nervix-server` The plan a ClickHouse table emitter's connector opens with keeps the client's entries in their order, the table name with each part as written, and the exact `MAX MESSAGES` and `MAX SIZE` of its `BATCH`. | Generated ordered client entries, qualified and unqualified table names, message limits biased to their bounds and size limits in every unit, v1 | 256 | 1024 bytes |
| `rabbitmq-ingestor-plan` | `nervix-server` A RabbitMQ queue ingestor keeps every part of the host acknowledgement policy and delivers the exact AMQP prefetch, and under NO ACK the exact window its client's INGESTOR block sets. NO ACK, sequential, and parallel delivery retain their behavior through planning and composition. | All delivery modes, the full AMQP prefetch range, NO ACK windows from 1 through 4,294,967,295, and bounded parsed timeouts and retry pacing, v2 | 256 | 1024 bytes |
| `zeromq-emitter-plan` | `nervix-server` The PUSH connector receives every resolved client entry in its original order, with the node's listener accept retry delay, and the host's start plan carries the declared batching policy | TCP addresses with IPv4, IPv6 or a hostname, IPC paths, explicit bind or connect and omitted bind, a connection limit and a handshake deadline on every listening client, a required message size up to one allocation, optional connection and send deadlines, accept retry delays up to two minutes, and rotated entry order, v7 | 256 | 256 bytes |
| `zeromq-announced-lengths` | `nervix-connector-zeromq` A peer's message reaches the PULL ingestor, its first frame as the payload, exactly when its frames' bytes and 32 bytes for each frame fit the client's `max_message_size`; otherwise the socket closes that peer's connection before reserving the frame past the limit, and the ingestor reads nothing of the message | Messages of one to three frames with short lengths, lengths at the limit's edges and any 64-bit length, sent by a scripted peer over loopback, v1 | 256 | 64 bytes |
| `zeromq-peer-frames` | `nervix-connector-zeromq` Once a peer's handshake is done, the PULL ingestor reads, in order, the first frame of each message the peer sends before its first command while the message fits the client's `max_message_size`, however many empty frames one read holds; at the peer's first command (a second `READY`, one the socket cannot parse or one it does not know) or first message past the limit, the socket closes that peer's connection without a panic, and the ingestor reads nothing more of it | One to three messages of a first frame of up to 255 bytes and up to 4,096 empty frames, well-formed `READY` commands and commands of up to 64 arbitrary bytes, sent by a scripted peer over loopback, v1 | 256 | 64 bytes |
| `redis-delivered-messages` | `nervix-connector-redis` delivered Redis Pub/Sub messages keep their exact channel, pattern and payload bytes and hand over the channel and pattern as text or null | RESP2 and RESP3 deliveries of arbitrary bytes, UTF-8 or not, v3 | 256 | 512 bytes |
| `redis-client-plan` | `nervix-connector-redis` a Redis client's entries and its subscription become the ingestor plan unchanged, and both directions read exactly the declared server, deadlines, `max_message_size` and pool lifetimes from them | plain and secure schemes, name, IPv4 and IPv6 hosts, optional port, percent-encoded credentials, database, protocol, CA file, message size and lifetimes, channels and patterns, v2 | 256 | 256 bytes |
| `redis-declared-outcomes` | `nervix-connector-redis` the Redis driver's replies reach the outcome of the ingestor or emitter declaration. Generic reply text is matched under `ERR`, and publish-size replies are transient in the ingestor | named codes and generic Redis errors with case and surrounding text, v2 | 256 | 128 bytes |
| `pulsar-unconfirmed-receipts` | `nervix-connector-pulsar` task-owned NO ACK receipts against an independent completion/count model, retaining the first typed failure and counting every unanswered receipt at finish | Zero to 100 hand-overs with confirmed, failed or unanswered receipts, collection between hand-overs and a finish deadline already expired or reached while waiting on a paused clock, v1 | 256 | 512 bytes |
| `pulsar-frame-limit` | `nervix-connector-pulsar` the driver's frame decoder, which every Pulsar connection reads with, against an oracle of the connection's limit, the client's own maximum message size and the frame padding, read independently from the driver: a larger frame refused from its size alone, naming both sizes, however much of it arrived; nothing taken while less than a frame within the limit is held; exactly one whole frame taken at a time; no frame within the limit refused for its size, and no panic | Maximum message sizes from none to 64 KiB, reads of one byte to most of a frame, and up to eight pings, frames up to four bytes either side of the limit and arbitrary bytes, v1 | 256 | 512 bytes |
| `emitter-batch-subdivision` | `nervix-server` batch candidates against the documented rule, message limit, compatibility and encoding bound | up to 96 members in three compatibility classes, failing containers, encodings that grow and shrink, v3 | 256 | 1024 bytes |
| `emitter-batch-packing` | `nervix-server` packed payloads and rejected rows against the documented packing of exact member encodings and container framing | generated schemaful codecs and rows in carriers across two relays, three branches, three envelopes and seals, `MAX SIZE` from below one member's container to above the whole run's, v34 | 256 | 4096 bytes |
| `codec-bounded-encodings` | `nervix-server` exact byte limits and container framing, with round trips for JAQ JSON and CBOR sequences | generated schemaful codecs and batches under limits short of, at, past and around each encoding, including containers of 24, 64 and 256 repeated members. Generated JAQ JSON and CBOR batches at the exact limit and one byte below, v34 | 256 | 4096 bytes |
| `emitter-row-preparations` | `nervix-server` row request preparations kept unchanged or refused with the first violation | preparations of up to 12 selected rows spoiled by repeated, swapped, dropped, foreign and refused members and empty requests, v1 | 256 | 256 bytes |
| `emitter-retained-payloads` | `nervix-server` retained payloads written unchanged in packing order and answered member by member | packing and write steps with delivered, rejected and unanswered records and failed writes over three buffered batches, whose payloads carry no headers, text or typed headers, message groups, the complete retained MQTT envelope and explicit key/source-partition destination, message IDs or reply subjects, v6 | 256 | 512 bytes |
| `sqs-batch-requests` | `nervix-connector-sqs` measured record sizes, refusals above 1 MiB, and batch requests within every limit, ended only by a limit | small bodies of one- to four-byte characters and, one body in eight, near-limit bodies; string, number and binary attributes; FIFO groups, v2 | 256 | 1024 bytes |
| `sqs-system-metadata` | `nervix-connector-sqs` exact system attribute projection, declared types and retained values, beside payloads, receipts and headers | absent/present fields, signed whole-millisecond timestamps, full U32 counts and U128-sized textual sequence numbers, v1 | 256 | 64 bytes |
| `sqs-service-answers` | `nervix-connector-sqs` request errors and batch entry failures keep their code and get exactly the outcome both SQS entities declare, by code and by a message fragment in any letter case, transient for the service's own fault and for undeclared answers, never printing the message | declared and undeclared codes, including the encryption key errors in both AWS spellings and credential refusals; messages with and without a declared fragment in mixed letter case; request answers naming the sender's fault, the service's or none, and entries of either fault, v2 | 256 | 64 bytes |
| `iceberg-declared-outcomes` | `nervix-connector-iceberg` typed catalog and storage failures keep their cause; an answer the declaration names keeps its external code and declared retry class, while a failure no driver names and a storage configuration refused before any request carry no code | generated diagnostic text of up to 96 bytes, applied to each typed answer, to each failure the drivers name only `Unexpected` and to a refused storage configuration, v2 | 256 | 96 bytes |
| `iceberg-nested-datetime-staging` | `nervix-connector-iceberg` staged nested-list schema and values against containing-microsecond division while preserving list boundaries | up to 16 generated UTC nanosecond timestamps in two list levels, including negative and boundary values, v1 | 256 | 160 bytes |
| `iceberg-table-projection` | `nervix-connector-iceberg` staged batches laid out as the table's schema: refused exactly when a required column is left out or mapped from an expression that can produce a null, naming the first such column, and otherwise every staged value unchanged in the table column of its name and null in every column left out | one to six long, string, widened integer and binary columns, required or optional, mapped or left out, in any `VALUES` order, from nullable and never-null expressions, up to eight rows with nulls, v1 | 256 | 512 bytes |
| `iceberg-staged-file-encoding` | `nervix-connector-iceberg` rows staged in an Iceberg staging file read back unchanged and their complete measured Parquet encoding, including its footer, equals the written file size | one to eight mapped rows with generated string values and integer IDs, v1 | 256 | 512 bytes |
| `iceberg-staging-file-spans` | `nervix-connector-iceberg` every contiguous span of the batches appended to one staging file reads back exactly the batches appended there, whichever appends wrote them, and a refused append leaves the file ending where its recorded batches end | one to six batches of generated nullable string rows with sequential IDs, split into appends at generated points, then a refused append of what remains, v1 | 128 | 1024 bytes |
| `http-poll-response-headers` | `nervix-connector-http` retains every valid UTF-8 value with exact bytes and repeat order, drops each invalid value alone, and counts it | up to 32 generated visible UTF-8 characters, including non-ASCII, and one of three invalid byte sequences between valid repeated values, v1 | 256 | 128 bytes |
| `http-response-judgement` | `nervix-connector-http` the outcome a statement's `ON RESPONSE` arms give an answer, and whether they ask for its body, against the first arm that names the status and has no condition or one the body satisfies, evaluated through the JAQ engine's JSON values | up to four arms of one to three statuses or hundreds each, with and without `WHERE JAQ` matchers that accept, refuse, yield nothing and fail, the `ANY` arm, every status from 100 to 599, and three JSON bodies or none, v1 | 64 | 128 bytes |
| `http-emitter-requests` | `nervix-connector-http` requests handed to hyper against every request head the statement declares and the body, the target's origin or absolute form, the transport's fields, the proxy's credentials, the declared empty length and the exact body, and the tunnel request for each target | methods that define request content, methods that define none, their ASCII case variants and extension methods, named, IPv4 and IPv6 origins with and without default ports, plain targets, declared application headers with and without `Accept` and with ASCII or non-ASCII UTF-8 values, bodies up to 64 bytes, HTTP/1.1, HTTP/2 and forwarded routes with and without proxy credentials, v3 | 256 | 512 bytes |
| `mqtt-ingestor-plan` | `nervix-connector-mqtt` rendered plan settings read back through the MQTT ingestor, including subscriptions, effective client identities, identity conflicts and the acknowledgement limit | one to four instances, explicit and default identities, clean and persistent sessions, every QoS, and acknowledged windows through the MQTT Receive Maximum, v2 | 256 | 128 bytes |
| `mqtt-broker-outcomes` | `nervix-connector-mqtt` MQTT reason codes and typed broker outcomes | failing PUBACK, PUBREC and PUBCOMP answers and CONNACK refusals, retaining the typed cause and decimal publish code, v1 | 128 | 8 bytes |
| `mqtt-publish-packets` | `nervix-connector-mqtt` measured PUBLISH sizes against the packet the client writes, the protocol's largest packet and the broker maximum | topics up to 128 bytes, every quality of service, publish and repeated user properties across property-length widths, payloads beside every Remaining Length width and the protocol limit, v2 | 256 | 512 bytes |
| `mqtt-publish-properties` | `nervix-connector-mqtt` complete publish-property mapping and packet encoding round trip, with exact packet measurement | optional fields, empty and 65,535-byte fields, Unicode strings, zero and maximum U32 expiry, repeated ordered user properties, every QoS and retain flag, v1 | 128 | 1024 bytes |
| `mqtt-publish-metadata` | `nervix-connector-mqtt` Every publish the client decodes and the driver admits hands over exactly one value of its declared type for each declared metadata field, in declared order, absent exactly where its packet carries none, and its MQTT 5 user properties in written order with their repeats. The row and the headers survive the copy a quiesce buffer retains. | publishes of every quality of service with generated topics and flags, each property absent, empty or set, and repeated user property names, v3 | 256 | 1024 bytes |
| `prometheus-sample-encoding` | `nervix-connector-prometheus` samples read through the production answer reader against the exact bytes of the declared object: labels of any spelling under `metric`, integer and float values, the API's non-finite strings, an instant of any nanosecond written as a decimal or behind an exponent, and a poll's declared metadata | generated vectors of labelled samples with every value kind, instants across the Unix-nanosecond range, arbitrary query text, v2 | 256 | 2048 bytes |
| `prometheus-query-plan` | `nervix-connector-prometheus` rendered client settings through plan conversion and instant-query URL construction, preserving the API root, PromQL, HTTP options and response byte bound | generated HTTP and HTTPS roots with a path prefix and credentials, query text, timeout and byte bound, v1 | 256 | 64 bytes |
| `prometheus-refused-queries` | `nervix-connector-prometheus` Every answer that refuses a query, read through the production answer reader and the classification of a failed poll, keeps exactly the status, `errorType` and `error` it states, has the outcome an oracle without the declaration gives its status and `errorType`, names its query if and only if it is a misconfiguration in the API's own words, and keeps its back-off hint if and only if it is transient. | every status code, each declared `errorType` and arbitrary words, arbitrary messages and queries, envelopes without one of their words, pages of other servers and answers that ask to slow down, v1 | 256 | 512 bytes |
| `postgres-insert-measures` | `nervix-connector-postgres` measured inserts against the statement, the parameters of its column-type check and the arrays the driver encodes, and the Bind message bound | up to eight rows of signed integers, UTF-8 strings and native byte arrays with null values and empty lists, every run of rows, v2 | 256 | 1024 bytes |
| `postgres-native-scalar-bindings` | `nervix-connector-postgres` preserves the order, validity and exact values of all native scalar mappings, including float bits, bytea octets and whole-microsecond UTC timestamps | four nullable values of each supported scalar type, v1 | 256 | 1024 bytes |
| `postgres-native-nested-bindings` | `nervix-connector-postgres` preserves list validity, shape, stride and every native bytea element, and binds the shape with the values for full and subdivided writes | null and empty outer lists, two rectangular nested lists of different shapes with nullable bytea elements, v1 | 256 | 128 bytes |
| `postgres-sqlstate-outcomes` | `nervix-connector-postgres` every SQLSTATE reaches the outcome the emitter's declared table gives it through a failed insert: a refused row is isolated, a refused setup is a misconfiguration and the code is kept | each declared code, a code of each declared class and any other five-character code, v1 | 256 | 64 bytes |
| `clickhouse-binary-request-size` | `nervix-connector-clickhouse` measured size matches the binary insert body including its header, and every selected row decodes to its original octets in request order | three binary strings, including an empty row and arbitrary bytes, across whole and subdivided requests, v1 | 256 | 1024 bytes |
| `clickhouse-exception-outcomes` | `nervix-connector-clickhouse` every exception the emitter's declared table names reaches its declared outcome through a failed insert, decided by the exception ClickHouse names last although its message quotes others: a refused row is rejected with the exception as its code, a refused setup is a misconfiguration and the code is kept | each declared exception after a message quoting any declared answer, the HTTP interface's refusal of a large body and any other exception name, v1 | 256 | 256 bytes |
| `mysql-insert-measures` | `nervix-connector-mysql` complete quoted SQL and parameter measure equals the driver's binary serializer | one-/two-part MySQL names, four nullable columns including native whole-microsecond datetime, one to eight rows, every conflict action and nonempty row range, v3 | 256 | 1024 bytes |
| `mysql-error-outcomes` | `nervix-connector-mysql` every MySQL answer reaches the outcome the emitter's declared table gives it, by its error number and then its SQLSTATE class, through a failed insert: a refused row is isolated, a refused setup is a misconfiguration that makes the emitter check its table again, and the answer is kept as the code | each declared error number with any SQLSTATE, a SQLSTATE of each declared class with any error number, and any other number and five-character SQLSTATE, v1 | 256 | 64 bytes |
| `mongodb-command-outcomes` | `nervix-connector-mongodb` declared outcomes and external codes on failed requests, with a missing-collection cause only for `NamespaceNotFound` | all declared codes, signed-code boundaries and an arbitrary signed code, v2 | 256 | 16 bytes |
| `mongodb-write-answers` | `nervix-connector-mongodb` answers for every row of a failed `insert_many` or `bulk_write` against a reference of the server's per-document account, and the failure that names the request and the write concern's code | writes of one to twelve rows, applied results of each kind, refusals for good and for retry, repeated refusals, answers beyond the write, write concern failures, v1 | 256 | 256 bytes |
| `mongodb-bson-mapping` | `nervix-connector-mongodb` complete BSON bytes and stored size against an independent typed document, including the generated identifier reservation | every declared scalar, float bits, nullable lists, null rows, mapped identifiers and nanosecond dates floored to milliseconds, v1 | 256 | 256 bytes |
| `websocket-signaling-protobuf-values` | `nervix-connector-websockets` complete signaling JSON through the production protobuf conversions, with double and float bit equality | explicit scalar presence, absent defaults, full-width integers, booleans, UTF-8 strings and up to eight repeated doubles and floats, v1 | 256 | 256 bytes |
| `websocket-signaling-protobuf-malformed` | `nervix-connector-websockets` typed refusal through the production protobuf decoder | invalid tags, truncated fixed-width fields and strings, oversized varints and incomplete packed floats, v1 | 256 | 256 bytes |
| `websocket-signaling-plans` | `nervix-server` A generated signaling declaration plans to its name, its wire format with every binding it pins, its data acceptance, its ordered steps with every program, capture and guard, and the exact duration its time limit names; the connector plan converted from it, over the message types of every format, reads back as the complete planned protocol. | current declarations of every wire format with one or more steps, pinned resource versions and configuration, boundary time limits in every unit, v3 | 256 | 512 bytes |
| `otel-hex-ids` | `nervix-connector-otel` complete identifier bytes and acceptance against a per-digit scalar reference, with exact refusal key and reason | nonzero trace, span and parent-span identifiers in all letter cases, arbitrary UTF-8 text, odd lengths, trailing spaces and all-zero identifiers, v1 | 256 | 128 bytes |
| `otel-status-outcomes` | `nervix-connector-otel` every OTLP status's outcome against the OTEL emitters' declared table and its documented fallback, with its external code read back | HTTP statuses 100 to 599 and gRPC status codes 0 to 16, declared, undeclared, server-error and 413 statuses, v1 | 256 | 3 bytes |
| `otel-request-division` | `nervix-connector-otel` the division of a refused Export request into one exact single-record request per record, with its resource, scope and metric. Export storage counts the capacity of the envelopes, records and nested body allocations. | logs, traces and gauge, sum and histogram metrics of two to eight records with drawn timestamps, bodies, identifiers and points, plus nested log bodies with spare capacity, v2 | 256 | 512 bytes |
| `models-header-pairs` | `nervix-models` complete percent-decoded header values and pair order, with normalized names | zero to four pairs with UTF-8 values, whitespace, commas, equals signs, percent signs and plus signs, v1 | 256 | 128 bytes |
| `models-otel-mappings` | `nervix-models` complete OTEL mapping JSON/archive round trips, exact field types and literal domains | bounded mappings, attributes, resource and scope; Arrow type candidates and signed severity/identifier literals, v4 | 256 | 128 bytes |

| `interconnect-slot-lifetimes` | `nervix-interconnect` Bounded slot claim, retire, replace and dial-update sequences preserve one worker per lifetime, irreversible retirement, shared slot identity for dial updates and exact pool capacities. | bounded slot claims, retirements, replacements and dial updates, v1 | 256 | 64 bytes |
| `relay-channel-lifetimes` | `nervix-server` Bounded bind, send, per-partition owner replacement, route replacement, eviction and teardown sequences over two partitions preserve channel identity and order, cancel exactly the replaced partition's or retired handles and bound retained live tables to active branches and destinations. | bind, send, one partition's owner replacement, route replacement, eviction and teardown sequences across branches of two partitions and destinations, v2 | 256 | 64 bytes |
| `endpoint-route-table` | `nervix-server` Bind, unbind, replace, teardown, a stopping domain's withdrawal and its calling off, and installation publish exactly the configured routes with their live ingestors in creation order, preserve other domains, keep a withdrawn ingestor's intake until it ends, prevent retained routes from admitting ended ingestor lifetimes, and report a missing route as final only in an installed table. | bind, unbind, replacement, teardown, withdrawal, restoration and installation sequences across domains, v3 | 256 | 64 bytes |
| `cluster-peer-clock-probes` | `nervix-server` A peer clock probe and every answer, a reading since the Unix epoch to the nanosecond at either end of the seconds range or a clock that reads before the epoch, round trip through the archive unchanged. | current peer probe and answer variants with boundary nanosecond readings, v2 | 256 | 64 bytes |
| `backup-streamed-state-records` | `nervix-backup` Kafka offsets and branch lifecycle records written from iterators equal the canonical rkyv encoding of their complete wire shape byte for byte and decode to the complete original records. | Kafka offsets and branch lifecycle records, including empty and ordered entries, absent or present Kafka applied-start generation, v33 | 256 | 4096 bytes |
| `client-ffi-host-columns` | `nervix-client-ffi` Every column a host builds, of every scalar, text, bytes, DECIMAL of digits at either end of each width and nested list type, nullable or not, reads back level by level unchanged from the built batch and from the batch its canonical Arrow IPC stream decodes to. | nullable and required scalar, text, byte, decimal and nested-list columns, v3 | 256 | 512 bytes |
| `models-external-names` | `nervix-models` Every external name type keeps its exact text, case and punctuation through parsing, display, conversions, JSON and the archive. | all external name kinds with case, punctuation and exact text, v13 | 256 | 512 bytes |
| `models-external-name-validation` | `nervix-models` On arbitrary text every external name type's parser, conversion, JSON decoder and archive decoder accept exactly the same text and keep it as written. | arbitrary text for every external name kind, v12 | 256 | 512 bytes |
| `models-prerequisite-records` | `nervix-models` A node's prerequisite record keeps every value through its gossip text and the archive and judges a peer as the written record does, fingerprints keep their digests through text, and a prerequisite mismatch keeps its kind and both values through the archive. | current node prerequisite records and peer values, v2 | 256 | 1024 bytes |
| `models-admission-verdicts` | `nervix-models` complete leader term and per-run accepted or prerequisite-refused outcomes with typed causes through gossip text | current leader verdicts on up to six runs under any term, v34 | 256 | 2048 bytes |
| `stopping-node-drain-wire` | `nervix-interconnect` Every current stopping-node drain action and every answer, with its complete report and unmoved reason, survives the production typed-request payload encoder and decoder. | current stopping-node drain actions, answers with complete reports and both unmoved reasons, v2 | 256 | 128 bytes |
| `held-memory-wire` | `nervix-interconnect` A node's request for another node's held memory and every answer survive the production typed-request payload encoder and decoder unchanged. | the request, and answers with a full-width total and a full-width line for state and every other kind of holder in report order or some kinds in any order, v2 | 128 | 256 bytes |
| `client-endpoints-awaited-wire` | `nervix-interconnect` A serving node's request for the client endpoints its refused opens await on another node, and every answer naming those that node executes, survive the production typed-request payload encoder and decoder unchanged. | up to four client ingestors and client emitters of generated domains in each request and answer, empty ones included, v1 | 128 | 256 bytes |
| `described-held-memory` | `nervix-server` held memory line of `DESCRIBE CLUSTER` and `SHOW NODES` reads back to its figures | full-width totals, a line for state and every other kind of holder in report order or some kinds in any order, and one-line unavailability reasons of any text, v2 | 128 | 256 bytes |
| `application-progress-wire` | `nervix-interconnect` Every current application progress query with the record its asker holds and its answer, progress report with its addressed leader and term, report receipt, and completion-peers query with the term it addresses and the view its follower holds and its answer with its held progress, every record with its HTTPS listener installation, survives the production typed-request payload encoder and decoder. | current application progress queries with and without a held record, records with absent and boundary phases and an absent, installed or failed HTTPS listener installation, reports, receipts, and completion-peers queries with and without a held view and their answers, v32 | 256 | 512 bytes |
| `domain-clock-attachment-wire` | `nervix-interconnect` Every current clock attachment request retains its complete domain, receiver incarnation, installed revision, generation and authority fence, and every receipt survives the production typed-request payload codec unchanged. | current attachments with boundary revisions, generations and every receipt variant, v27 | 256 | 256 bytes |
| `inferencer-describe-envelope` | `nervix-interconnect` complete bounded request/response wire equality and summary JSON equality | exact domain/name/unit and schema/model identity, stateless/stateful counts, session counts and bytes, full-width optional revisions, ordered replica progress and typed refusal, v2 | 256 | 256 bytes |
| `runtime-checkpoint-description-wire` | `nervix-interconnect` A current checkpoint description preserves presence, revision, full byte length and digest through the production replication response encoder and decoder. | absent and present checkpoint descriptions with boundary lengths and digests, v3 | 256 | 64 bytes |
| `runtime-state-replication-wire` | `nervix-interconnect` Every current runtime-state request, reply, offer and readiness switch retains its complete placement, state/schema/generation, model kind, ordered branch fields and nested float bits, counters, captured recovery budget and round identity, checkpoint length/digest, offered revision or described checkpoint, lifecycle revision and catalog cursor, readiness, incarnation and switch number, listing and refusal variant, and a forced recovery's outcome with every state it reset and why, through its production pool-class codec, releasing all charges. | all current runtime-state request and reply variants with nested branch and placement fields, full-width counts and representable selection indices, v43 | 256 | 2048 bytes |
| `runtime-state-replication-malformed` | `nervix-interconnect` Bounded damaged current runtime-state requests and responses either decode or fail with a typed decode outcome; empty frames and zero-byte encoding limits refuse every message kind, and no command or bulk charge survives. | damaged current requests and replies from valid selections, empty frames and zero-size limits, v43 | 256 | 2048 bytes |
| `runtime-checkpoint-listing-owner` | `nervix-server` Absent, restarted and continued owner listings retain their complete ordered branch keys, state/schema/generation, cursor, revisions, continuation flag and float bits across the semantic conversion and production replication response codec. | absent, restarted and continued listings with ordered entries and cursors, v7 | 256 | 2048 bytes |
| `runtime-checkpoint-listing-malformed` | `nervix-server` Structurally valid production-wire listings with empty keys, invalid field names, invalid datetime text or non-finite scalar/nested floats in either removed or revised entries fail the owner's typed BranchKey boundary, releasing their codec charges. | wire listings with malformed keys, fields, datetime text and scalar or nested floats, v7 | 256 | 2048 bytes |
| `simd-byte-classes` | `nervix-simd-kernels` At every supported SIMD level and the scalar fallback, the first member of a generated buffer, and every member a forward scan finds after each generated jump, equal the scalar definition of a range-only, a listed-only and a mixed byte class. | generated byte buffers and range, listed and mixed classes at all supported SIMD levels, v1 | 256 | 512 bytes |
| `simd-xml-chars` | `nervix-simd-kernels` At every supported SIMD level, the one-pass verdict on generated bytes equals standard UTF-8 decoding followed by the XML 1.0 Char production, invalid UTF-8 outranking an excluded character, and the check of valid text agrees with it. | arbitrary bytes including invalid UTF-8 and XML-excluded characters, v1 | 256 | 1024 bytes |
| `syslog-stream-framing` | `nervix-connector-syslog` However reads split a generated RFC 6587 stream, under a connection's declared framing or none, the stream decoder yields exactly the frames and the ending, clean, incomplete or the typed framing failure, that framing the whole stream defines. | RFC 6587 streams split at generated read boundaries, under every declared framing and none, with clean and incomplete endings, v2 | 256 | 512 bytes |
| `syslog-client-sides` | `nervix-models` Every valid SYSLOG client of either side preserves its complete address, transport, framing, message bound and TLS files through the entries that declare it, and a key only the other side reads refuses the client by name. | listener and collector clients over every transport and framing, with literal IPv4 and IPv6 binds, target names and optional client authorities, v1 | 256 | 16 bytes |
| `syslog-listener-metadata` | `nervix-connector-syslog` A frame's complete peer address, transport and optional verified TLS client subject survive the production metadata visit and retention after its message is dropped. | UDP, TCP and TLS peers, IPv4/IPv6 addresses and optional client subjects, v2 | 256 | 64 bytes |
| `rabbitmq-client-address` | `nervix-connector-rabbitmq` Every generated amqp or amqps address, with percent-encoded credentials and virtual host, a name, IPv4 or IPv6 host, an optional nonzero port and Lapin's query options, names exactly the scheme, credentials, host, port, virtual host and options it was written from, a zero connection timeout read as none as Lapin reads it, through the one owner that reads it before commit and for every connection. | `amqp` and `amqps` URIs with optional credentials, name, IPv4 and IPv6 hosts, optional ports, virtual hosts and every Lapin query option, v1 | 256 | 256 bytes |
| `rabbitmq-amqp-properties` | `nervix-connector-rabbitmq` complete production AMQP property conversion and serializer/parser equality, with every field and presence bit checked | every declared key, optional timestamps including the epoch, persistent and transient messages, UTF-8 short strings through 255 bytes and independent headers, v1 | 256 | 64 bytes |
| `rabbitmq-ingestor-max-message-size` | `nervix-connector-rabbitmq` Every max_message_size the RabbitMQ client declaration accepts for a queue ingestor, written as plain decimal digits from one byte to the largest u64 count with up to three leading zeroes, opens the ingestor with exactly that limit, and zero, the one count it refuses, the ingestor refuses too, naming the value. | counts from zero through u64::MAX, including every boundary, written with up to three leading zeroes, v1 | 256 | 16 bytes |
| `rabbitmq-broker-answers` | `nervix-connector-rabbitmq` Every channel or connection close the AMQP codec writes reads back with its reply code, its external code and its reply text, has exactly the outcome an emitter and an ingestor declare for it, by its code and otherwise by its text, and names a message-size limit if and only if it is a 406 whose text is the broker's size refusal. | channel and connection closes with every AMQP reply code and codes it does not define, the broker's size refusals, another failed precondition and printable ASCII reply texts, v1 | 256 | 48 bytes |
| `syslog-message-encoding` | `nervix-server` Every fixed SYSLOG field keeps its complete RFC 5424 bytes; an independent parser agrees on every semantic field, and representable canonical records round trip through Arrow with every field and null intact. | all priorities, optional fields, Arrow timestamp extremes, UTF-8 messages and ordered escaped structured data, v1 | 256 | 4096 bytes |
| `syslog-encoding-bounds` | `nervix-server` A row, retained member and ordered batch frame completes with exactly its full bytes if and only if they fit the byte limit; a frame uses the first timestamp, combines identical headers and distinguishes a changed header. | one to four complete messages, shared or changed headers and exact, short and larger byte limits, v1 | 256 | 4096 bytes |
| `syslog-message-malformed` | `nervix-server` An arbitrary bounded RFC 5424 tail either appends one complete row or fails with a typed decode error, without publishing a partial row or changing its preceding complete row. | arbitrary tails including invalid UTF-8, truncated headers and structured data, v1 | 256 | 512 bytes |
| `syslog-structured-data` | `nervix-server` For generated text, the scanner-based RFC 5424 structured-data parser and header check report exactly the length, or the failing byte and typed reason, of the per-byte reading of the grammar. | generated RFC 5424 structured-data and header text, valid or malformed, v1 | 256 | 512 bytes |
| `paced-simulation-records` | `nervix-paced-simulation` Every ledger and effect-store record the paced simulation driver writes reads back from its one JSON line as the complete original record, timestamps to the nanosecond and escaped text included. | current simulation ledger and effect-store records, escaped text and nanosecond times, v1 | 256 | 96 bytes |
| `state-replication-routing` | `nervix-server` Frame acknowledgements reach only the current installed state; replacement, identity publication and teardown never attach a retained route to its successor, across interleaved entities and branches. | acknowledgement, replacement, identity publication and teardown sequences, v1 | 256 | 64 bytes |
| `materialized-publication-lifetimes` | `nervix-server` Bounded update, capture, delete and rebind sequences preserve strict high/low timestamp selection, ties, branch identities, revision and lifecycle generations; every captured snapshot restores its complete Arrow schema, logical values and metadata despite subsequent live changes. | update, capture, delete and rebind sequences with timestamp ties and nested Arrow snapshots, v1 | 256 | 64 bytes |
| `deadlock-order-normalization` | `nervix-deadlock` Cyclic rotation normalizes directed lock instances without losing modes, lifetimes, source context or multiplicity; deduplication retains the complete cycle and counts callbacks. | directed lock cycles with modes, repeated instances and source contexts, v1 | 256 | 4096 bytes |
| `wasm-protocol-malformed` | `nervix-wasm-protocol` Short and arbitrary current guest messages return the owning typed error or a completely decoded value without panic. | short and arbitrary current guest-message bytes, v3 | 256 | 4096 bytes |
| `deadlock-order-bounds` | `nervix-deadlock` Current order evidence with disconnected, repeated, missing or excessive identities, edges, witnesses, multiplicity or invalid reviews is refused at its owning conversion. | current order evidence with disconnected, repeated, missing or excessive graph elements, v1 | 256 | 1024 bytes |
| `wasm-branch-metadata` | `nervix-wasm-protocol` Every current schema type, optional field, branch identity and schema order survives both production encoders and verified decoding. | all current schema types, optional fields and ordered branch identities, v30 | 256 | 2048 bytes |
| `wasm-envelopes` | `nervix-wasm-protocol` Input and output envelopes preserve complete opaque bytes, token sidecars, typed absence, routes and column order across verified borrowed and owned views. | input and output envelopes with bytes, token sidecars, routes and column order, v30 | 256 | 2048 bytes |
| `wasm-snapshots` | `nervix-wasm-protocol` Current snapshot envelopes preserve every init and opaque application-state byte, including empty state. | current snapshot envelopes with empty and nonempty init and application bytes, v30 | 256 | 2048 bytes |
| `wasm-state-descriptions` | `nervix-wasm-protocol` Current state descriptions, including one of no sections, preserve every section's schema, its nested field types, nullability and order, and its opaque row bytes across the owned decoder and the borrowed view, which lends the rows from the message. | state descriptions of up to four sections with schemas, nested types and opaque rows, and the description of no sections, v11 | 256 | 2048 bytes |
| `wasm-abi-codes` | `nervix-wasm-protocol` Reset answers and saved-envelope/application rejection verdicts round trip their own ABI codes and classify every other code as absent. | current reset and rejection verdict codes plus other ABI code values, v1 | 256 | 16 bytes |
| `wasm-host-schema` | `nervix-wasm` The host ABI schema projection preserves names, exact nested types, nullability and order, and the schema and types a guest sends back convert to exactly the projected host schema and Nervix types; sensitivity stays an explicit host execution rule. | host ABI schemas with nested types, nullability and ordered fields, v34 | 256 | 2048 bytes |
| `wasm-host-state-descriptions` | `nervix-wasm` A decoded state description reaches the host with every section's schema, nested types, nullability, order and row bytes, and each declared type either names exactly the Nervix type it projects back to or, for an ARRAY of zero elements at any depth, is refused as such. | guest state descriptions with nested and zero-length array types, v12 | 256 | 2048 bytes |
| `wasm-host-envelopes` | `nervix-wasm` Native host envelope conversions preserve complete protocol values, sidecars and retained output bytes after dropping the decoded owner. | native host envelopes with protocol values, sidecars and retained output bytes, v34 | 256 | 2048 bytes |
| `wasm-sdk-snapshots` | `nervix-wasm-sdk` SDK saves restore every opaque byte under the same branch contract or domain rename; a different branch configuration never calls application restore. | SDK snapshots with branch-preserving and branch-changing restore contexts, v30 | 256 | 2048 bytes |
| `wasm-sdk-rejections` | `nervix-wasm-sdk` Snapshot, init metadata and application-state rejection retain their owning typed contexts and distinct restore verdicts. | snapshot, init-metadata and application-state rejection variants, v30 | 256 | 2048 bytes |
| `wasm-sdk-input` | `nervix-wasm-sdk` SDK input preserves every Arrow schema, logical value bit, null, nested collection and sidecar through IPC and cloned buffer ownership. | Arrow input schemas, nested values, nulls and sidecars under cloned ownership, v2 | 128 | 2048 bytes |
| `wasm-sdk-output` | `nervix-wasm-sdk` SDK output preserves the complete shared generated column pool, routed references, sidecars and ordered callback emissions. | shared column pools, routed references, sidecars and ordered callback emissions, v30 | 128 | 2048 bytes |
| `wasm-state-descriptors` | `nervix-backup` Every current durable WASM descriptor preserves complete names, schema, branch identities and values, generation and revision; scalar floats preserve every bit. | current durable descriptors with branches, schema, generations and float bits, v33 | 256 | 2048 bytes |
| `wasm-state-descriptors-malformed` | `nervix-backup` Malformed descriptor bytes and out-of-domain current fields free every decoding allocation and return the owning typed archive failure before runtime installation. | malformed descriptor bytes and out-of-domain current fields, v33 | 256 | 4096 bytes |
| `wasm-protocol-corruption` | `nervix-wasm-protocol` Truncated frames, declared-size mismatches, invalid identifiers, offsets and vector counts fail before decoding or effects for every current message family. | truncated frames, size mismatches and invalid identifiers, offsets or counts, v31 | 256 | 2048 bytes |
| `wasm-protocol-tags` | `nervix-wasm-protocol` Unknown current union, processor-type and column-source tags, missing nested types and nonzero uninitialized indices yield the owning typed protocol error. | unknown union and source tags, missing nested types and uninitialized indices, v3 | 256 | 64 bytes |
| `udf-duration-columns` | `nervix-roto` A DURATION column crosses the Roto column bridge into a UDF and back, and through its nanosecond view, with every value, null and row and its exact Duration(Nanosecond) or Int64 type. | up to 64 durations each a signed-range boundary, zero, an arbitrary length or null, v1 | 256 | 1024 bytes |
| `wasm-stored-checkpoints` | `nervix-server` Stored checkpoint variants preserve complete bytes, revision, length and digest with fixed-size segmented headers; keys preserve complete typed placement and exact branch text, chunk-set projection preserves placement and revision with a cursor beyond every offset, and reset identity stays scoped to its selected branch. | stored checkpoint variants, segmented headers, placement keys and chunk-set cursors, v34 | 256 | 2048 bytes |
| `wasm-stored-checkpoints-malformed` | `nervix-server` Arbitrary stored checkpoints free every decoding allocation and fail with their owning typed error or decode completely and deterministically within the input budget. | arbitrary checkpoint bytes and bounded decoding allocations, v7 | 256 | 4096 bytes |
| `restore-native-lifecycle` | `nervix-server` Streaming native lifecycle encoding preserves every current typed branch field including nested arrays, vector kinds and float bits, timestamp and incarnation in order. | streamed lifecycle records with typed branches, nested values and timestamps, v9 | 256 | 2048 bytes |
| `restore-native-kafka` | `nervix-server` Streaming native Kafka encoding preserves the complete ordered current topic, partition and next-offset set, including the optional applied-start generation, empty sets and integer boundaries. | ordered Kafka topic, partition and next-offset sets, including empty and boundary values, absent or present Kafka applied-start generation, v7 | 256 | 2048 bytes |
| `backup-native-lifecycle` | `nervix-server` A stored native lifecycle streams the archive record of every branch's typed key, nested arrays, vector kinds and float bits, last ingestion and incarnation in LRU order, with its revision and identity. | stored lifecycle states with branch values, revisions and LRU order, v10 | 256 | 2048 bytes |
| `backup-native-kafka` | `nervix-server` A stored native Kafka offset checkpoint in any partition order, with partitions recorded more than once, streams the archive record of every partition in topic and partition order with its last recorded next offset, and the exact optional applied-start generation, as the runtime's own decoding reads them. | stored offset checkpoints with repeated partitions in arbitrary order, absent or present Kafka applied-start generation, v6 | 256 | 2048 bytes |
| `remote-correlation-lifetimes` | `nervix-server` A sequential reference model predicts every record and admission identity and outcome after bounded single/batch/detached registration, admission closure and reclamation, single/bulk admission by one of three receiver runs, Alive and ordered parked/resumed progress, terminal replies, clear, sweeps after a receiver run is replaced or its node leaves membership, admission-bound sweeps, memory refusal and shutdown; a record a live run admitted never expires however often it is swept, and exact per-receiver expirations, stale and foreign-row rejection, FIFO reuse before fresh claims, ever-claimed scan positions, tracker progress and complete capacity/relay-memory reclamation agree at every step. | bounded registration, admission, reply, membership, sweep, reclamation and shutdown sequences, v3 | 256 | 256 bytes |
| `relay-admission-owners` | `nervix-interconnect` Bounded reservation, body, admission, rejection, cancellation, peer epoch and owner ending sequences preserve every terminal verdict, keep the watermarks charged exactly what they hold, and reclaim configured capacity and relay memory. | reservation, body, admission, rejection, cancellation and owner-ending sequences, v3 | 256 | 64 bytes |
| `relay-channel-watermark-turnover` | `nervix-interconnect` Channel openings and continuations whose deliveries capture a short or the default total admission budget, decided outcomes whose deliveries return at once or later, continuations asked for in the receiver's grant order, delayed repeats carrying the budget their delivery captured, sweeps past either retention and late outcome returns through a peer owner never admit one delivery identity twice, always admit a channel opened after every forgotten one, give a channel whose latest outcome is decided its next position before that outcome's delivery returns, answer one it forgot as retired or unopened and the query and cancellation of that continuation as retired or indeterminate without recording anything, keep its watermarks and retired-channel floors charged exactly what they hold, and return all relay memory once the peer ends. | channel openings, decisions, delayed returns, continuations and sweeps across two retentions, v5 | 256 | 96 bytes |
| `runtime-window-sketch-panes` | `nervix-server` Admitting generated rows in runs and stepping past the oldest leaves every distinct, quantile and top-k pane equal to an empty sketch that admitted exactly that pane's retained rows in order, with no pane lacking a contributing row. | generated row runs, pane expirations and distinct, quantile and top-k sketches, v1 | 256 | 2048 bytes |
| `kafka-partition-offsets` | `nervix-connector-kafka` Generated acknowledged and rejected positions fold to each topic partition's latest offset and earliest rejected message, in topic and partition order, whatever their order and repetition, and a position with no message before it is refused. | acknowledged and rejected topic-partition positions, reordered and repeated, v1 | 256 | 1024 bytes |
| `kafka-record-create-times` | `nervix-connector-kafka` A Unix-nanosecond timestamp whose millisecond is after the Unix epoch becomes the Kafka create time of exactly that millisecond, which reads back as the timestamp floored to it; every millisecond after the epoch round-trips unchanged; and every earlier timestamp is refused, naming that timestamp. | timestamps within three milliseconds of the Unix epoch, at the ends of the Unix-nanosecond range and anywhere between, v1 | 256 | 64 bytes |
| `sentry-event-models` | `nervix-models` complete event Model equality through JSON and archive encodings, retaining authored platform presence | omitted, empty, Unicode and arbitrary bounded platform strings, v1 | 128 | 128 bytes |
| `sentry-prepared-envelopes` | `nervix-connector-sentry` One prepared Sentry envelope preserves every supplied event field, event-id spelling, timestamp and platform, fills only absent defaults, frames the complete event with its exact byte length, and every HTTP attempt sends those identical prepared bytes. | bounded event fields, IDs, timestamps, platforms, configured platform defaults and repeated HTTP attempts, v2 | 128 | 128 bytes |
| `sentry-refused-envelopes` | `nervix-connector-sentry` Every answer that did not take its envelope settles its event as an oracle without the declaration says of its status: `400`, `413` and `422` reject the record, with the destination's limit as the class of a `413` alone, `401`, `403` and `404` are misconfigurations and every other status is transient; whatever it ends in keeps the status as its typed cause or text and as its external code, and the failure keeps the longer of the waits its headers state if and only if it is transient. | every status that does not take an envelope, absent, whole, repeated and fractional `Retry-After` fields and three-quota `X-Sentry-Rate-Limits` values, v1 | 256 | 64 bytes |
| `sentry-emitter-plan` | `nervix-server` The plan a Sentry emitter's connector opens with, read back, is what its statement and its client declare: the project the client's `dsn` names, with its scheme, keys, host, port, path and id, the client's other settings in their order, and the platform the statement declares or the default | Generated Sentry emitters and client settings of any keys and values, the `dsn` among them at any position and under either capitalization, DSNs of either scheme with an optional secret key, any port and zero to two path segments, v4 | 256 | 1024 bytes |
| `http-emitter-plan` | `nervix-server` The plan an HTTP request emitter's connector opens with, read back, is what its statement and its client declare: the method as written, the path normalized on the client's origin with its query, the declared literal and client-secret headers in written order, the client's settings in their order, the arms that judge its answers, and the cluster's header bounds when it opens | Generated HTTP request emitters over named, IPv4 and IPv6 origins with and without ports, content-defining, contentless and extension methods with a codec body or none, plain paths with an optional query and a dot segment the origin removes, up to four literal or client-secret headers, and up to four `ON RESPONSE` arms with and without `WHERE JAQ` conditions, v3 | 256 | 1024 bytes |
| `mqtt-session-retirement-payments` | `nervix-server` A request to record an MQTT session retirement payment, with its domain, ingestor instance unit and record generation, and every answer to it survive the production command codec unchanged. | domains and ingestor names across the name rule, every instance unit and record generation, the commit and each refusal, v1 | 256 | 256 bytes |
| `ingestor-describe-envelope` | `nervix-server` A current runtime ingestor report survives the describe envelope conversion and the production command response codec unchanged. It includes readiness, quiesce and its counters, redeliveries, oversized payloads, backpressure, decode rejection count and the last rejection's reference, refuser, Kafka or IPv4 and IPv6 Syslog position, sorted fields, message and instant. It also includes the connection error and whether it is transient or misconfigured, reconnect state and honored back-off hint, Kafka domain offsets, client producer gauges, rate-limit hold, throttle, hold time, rejection and program rejection counters, and ordered source and edge metric lines. | current ingestor reports with counters, positions, diagnostics and ordered source and edge metrics, v39 | 256 | 2048 bytes |
| `dns-operation-budget` | `nervix-dns` An operation budget never grows back as time passes, what is left of it is the total less the elapsed time and never less than nothing, the lookup's share never outlives what is left or its own bound, and the equal shares each address attempt takes of what is left together never outlast the budget or waste a nanosecond per answer. | total and lookup durations, elapsed time and address-attempt counts, v1 | 256 | 256 bytes |
| `endpoint-acknowledgement-body` | `nervix-server` The one-way endpoint reply projection encodes exactly the complete existing client outcome class and cause object for every outcome a request can reach, with fixed labels, bounded bytes and no payload or diagnostics; local refusal and downstream rejection share the same cause, a full window, a full pause buffer and an unfolding the node refuses share busy, and expiry or intake loss before replay shares suspended. | every endpoint request outcome's client outcome class and cause object without payloads, v4 | 256 | 64 bytes |
| `websocket-acknowledgement-values` | `nervix-connector-websockets` Every complete bounded outcome/cause string object survives the production acknowledgement encoder and decoder in JSON, YAML, CBOR and protobuf; RAW carries an exact JSON representation. | bounded outcome/cause objects across JSON, YAML, CBOR, protobuf and RAW, v1 | 256 | 64 bytes |
| `jaq-yaml-string-values` | `nervix-jaq` Complete bounded current objects preserve every string key and value, whitespace, nested member order, array element, null and scalar through the production YAML writer and reader. | nested objects and arrays with arbitrary string keys, values and scalar kinds, v1 | 256 | 64 bytes |
| `websocket-retained-metadata` | `nervix-server` Both current WebSockets data-frame kinds, the exact immutable connection header snapshot, every header value and duplicate-header order survive the production quiesce retain/replay boundary without copying the snapshot. | both data-frame kinds with ordered duplicate headers and retained snapshots, v1 | 256 | 32 bytes |
| `ingest-metadata-projection` | `nervix-server` Every declared metadata value, including absence, typed transport failure, unrepresentable values and borrowed or rendered scalar boundaries, survives capture and quiesce replay with ordered headers, shared header identity and transport position. Projection builds only requested columns in declaration order, evaluates deferred producers only for requested fields, retains each typed failure instance, and refuses exactly rows with an invalid or unrepresentable requested field, naming the first such field. No field is visited when none is read. | every metadata type, repeated and reordered read sets, eager and deferred producers, absent, typed-invalid, unrepresentable, borrowed and rendered values, ordered headers and Kafka or syslog positions, v4 | 256 | 1024 bytes |
| `kafka-record-metadata` | `nervix-connector-kafka` Every complete record metadata row survives the production Kafka message adapter and retained replay, preserving topic, partition, offset, nullable binary key, exact millisecond timestamp or the description of milliseconds no `DATETIME` holds, its kind, tombstone distinction, payload and transport position. | current records with keys and payloads of at most 16 bytes, missing and empty values, all timestamp kinds, signed-nanosecond instants and milliseconds past either end of them up to the signed-millisecond extremes, v3 | 256 | 128 bytes |
| `kafka-record-headers` | `nervix-connector-kafka` The production writer and reader preserve every header name and value in order, including repeated names, exact spelling, empty strings and whole names with zero bytes apart from their prefixes. | up to eight writes, case variants, names with a zero byte inside and first, and a generated name with up to 16 UTF-8 characters, zero bytes included, values with up to 16 UTF-8 characters, v2 | 256 | 1024 bytes |
| `nats-delivery-metadata` | `nervix-connector-nats` complete delivery metadata and ordered headers survive borrowed projection and retention | valid subject and delivery identities, full-width positive U64 sequence/count, signed nanosecond timestamp, absent or interleaved headers, v1 | 256 | 64 bytes |
| `nats-ordered-header-transport` | `nervix-connector-nats` driver encoding, ordered frame decoding and retained headers agree | zero to eight exact-case repeated names, bounded long names, Unicode values, whitespace, optional continuation folding and arbitrary three-byte payloads, v1 | 256 | 64 bytes |
| `nats-refusal-notices` | `nervix-connector-nats` Every notice in which a NATS server refuses a publish, or a subscription with or without a queue group, reads back as the server wrote it and has exactly the outcome each NATS entity declares for it. | generated subjects of one to four printable tokens, with and without a queue group, for publish and subscription refusals against every NATS entity's declared outcomes, v1 | 256 | 40 bytes |
| `nats-jetstream-answers` | `nervix-connector-nats` Every JetStream error the driver's parser reads keeps its error code as the emitter's external code and has exactly the outcome the NATS STREAM emitter declares for that code. | the codes the emitter declares, codes it declares nothing for and arbitrary 32-bit codes, with every status the server answers and printable descriptions, v1 | 256 | 24 bytes |
| `pulsar-message-metadata` | `nervix-connector-pulsar` Complete Pulsar metadata and retained replay preserve message identity, its native partition metadata, both instants, nullable keys, producer, sequence, the protocol redelivery count (omission means zero), ordered repeated properties, payload and acknowledgement position. | current messages with text keys and producer names of at most 8 Unicode characters, binary keys of at most 8 bytes, payloads of at most 16 bytes, absent and empty values, supported numeric identities/counts and instants, v2 | 256 | 256 bytes |
| `endpoint-request-metadata` | `nervix-server` Every endpoint request's method, path, present, empty or absent query, IPv4 or IPv6 peer and Host value in either letter case with or without a port, and every WebSocket frame's kind, peer and path, hand over exactly the values their entity declares in declared order and of each declared type, the host as routing reads it; they survive the quiesce buffer's retain and replay with the request's ordered headers and the connection's shared header snapshot, and a group reading every declared field builds each column with them. | endpoint requests with queries, peers, mixed-case hosts and ports and headers beyond ASCII, and text or binary frames with shared snapshots, v8 | 256 | 256 bytes |
| `websocket-client-config` | `nervix-models` Every bounded valid ws/wss configuration preserves the complete endpoint, connection and ping durations, effective idle deadline, handshake capacity, message/frame limits and write buffer while applying the declared TLS pairing rules. | valid ws/wss endpoints, deadlines, capacities, write buffers and TLS pairings, v3 | 256 | 32 bytes |
| `mqtt-client-config` | `nervix-models` Every bounded valid mqtt/mqtts client configuration parses to exactly its broker host and port, transport and TLS files, identity, username and password, whole-second keep-alive and publish admission bound, taking the declared keep-alive and admission defaults where they are omitted. | domain, IPv4 and IPv6 brokers on every port, mqtt and mqtts with and without a client identity, optional identities, credentials, keep-alives and admission bounds up to MQTT's largest packet, v1 | 256 | 32 bytes |
| `websocket-upgrade-headers` | `nervix-models` Every bounded canonical upgrade-header collection, with or without a subprotocol offer already written as unique tokens joined by commas, preserves all names, values and order through the production validated representation; malformed and canonicalizing cases have separate owner tests. | bounded canonical header names and values in order, with an optional canonical offer of up to three tokens, v2 | 256 | 32 bytes |
| `websocket-subprotocol-offers` | `nervix-models` Every offer of unique subprotocol tokens, written with any spaces or tabs around its commas, validates to exactly its tokens in written order joined by commas alone. | four unique subprotocol tokens with spaces, tabs or nothing around each comma, v1 | 256 | 32 bytes |
| `client-capabilities-command-line` | `nervix-cli` client capability flags preserve every deadline, retry and restoration backoff bound, subscription and notice retention bound, request/upload/restore frame and call queue capacity, keepalive interval and timeout, HTTP/2 receive window, header list and send buffer bound, error-reset and remembered-reset count, reset-stream duration, data frame budget share, empty DATA frame count and connection attempt delay through rendering, parsing and validated projection. | valid bounded options with fractional durations, ordered backoff pairs, positive capacities, notice byte bounds, windows from each smallest through the HTTP/2 maximum, positive 32-bit HTTP/2 limits, counts and shares and delays within RFC 8305's bounds, v6 | 128 | 224 bytes |
| `fatal-shutdown-reports` | `nervix-server` The first fatal cause and deadline survive every later report, and an immediate exit stays in force | bounded sequences of ordinary stop requests, gossip and public listener endings, and reports requiring immediate exit, v1 | 128 | 32 bytes |
| `node-settings-command-line` | `nervix-server` Current node settings and optional capability requests of every group, with scalar validation, Raft timings ordered in whole milliseconds and explicit watermarks paired and ordered, render as the server's options and read back unchanged without losing omission; detected-capacity relationships are checked by their owners after detection. Every duration and byte quantity help prints reads back as the same value. | valid settings across groups, transport, resolver, database and consensus capacities, optional data-path, password and control permits, memory and operation requests, runtime threads, capacity overrides and peer receive bounds, resolved TLS suite/group lists, ordered Raft timings, paired memory watermarks, engine admission/cache bounds, connector host/runtime and gossip capacities, independent planned and fatal shutdown durations, coherent ACK seed timings, complete listener bounds, trace export capabilities with a batch within its queue and web console pacing with a longest backoff at least each first wait, v61 | 256 | 2048 bytes |

Each target declares its Cargo manifest. Product targets use the root workspace; the five `typed-*`
compiler-tooling properties use `tools/nervix-lint/Cargo.toml`. The shared runner discovers declared tooling workspaces
from root metadata and uses the selected manifest in ordinary, sanitizer, replay and qualification
commands. Compiler executions are fixture checks, not work done in each fuzz iteration.

A target names the test executable that holds its property: its package's library unit tests,
`lib`, the unit tests of one of its binaries, `bin:<name>`, or one integration test,
`test:<name>`. The web console's backup dialog belongs to the console's browser binary, whose unit
tests compile natively, so its properties are `bin:nervix-web-console` targets; Bolero and the
generators stay development dependencies outside the browser's graph.
Before instrumenting a target, the runner reads Cargo metadata to resolve its package, target kind,
name and source root. It selects the emitted executable by that identity, including integration
tests in folders, a binary's unit tests beside a library of the same name, and explicitly
configured library or test paths. A missing or ambiguous Cargo target or executable fails the run
before the campaign starts.

The sanitizer shards budget instrumented builds separately from each target's bounded campaign.
Each shard job has a four-hour limit; per-build, per-case and per-campaign deadlines remain
enforced by the shared runner. Validation uses a 16-CPU runner and a two-hour limit
to complete Clippy and the declared compiler synchronization matrix from a cold cache. Bolero
inventory and compiled discovery run through the dedicated Bolero commands and workflow.
The native extra-checks job has a 16-CPU runner too and the same two-hour limit for ordinary
instrumentation and per-mode primitive conformance; the Shuttle and Loom suites run in jobs of
their own.

The inventory also records exact full test names, required features, corpus paths, case timeouts
and each invariant. Its corpus path is Bolero's source-adjacent
`__fuzz__/<test-name>/corpus` directory. Ordinary tests replay those files before
randomized cases; checked-in corpus inputs are regression cases. Each target starts with
current-domain boundary seeds. Generated fuzz corpus and crash files live in retained artifacts
under `target/bolero/runs`. Promote a verified minimized failure to the checked-in corpus
when it remains a meaningful regression for the current domain. Breaking shape changes replace
obsolete seeds.

The [storage representation coverage map](https://github.com/nervix-io/nervix/blob/main/tests/storage-representation-coverage.md)
ties the consensus, registry, runtime-state and resource store targets to the stored shapes they
cover, their complete oracles, the projections their keys make and their corruption boundaries.
A filter selects every target whose ID or test name contains it, so `just test-bolero runtime-state`
runs the runtime-state store targets and `just test-bolero storage::` the consensus and registry
storage targets.

The [client representation coverage map](https://github.com/nervix-io/nervix/blob/main/tests/client-representation-coverage.md)
ties the client targets to current schema families, complete oracles, ownership and malformed-input
boundaries. Request, reply and event coverage checks compare generated families with the schema's
union declarations, so adding a family requires extending its generator.

The [Arrow, codec and interconnect representation coverage map](https://github.com/nervix-io/nervix/blob/main/tests/arrow-representation-coverage.md)
ties the relay body, producer batch, client emitter delivery, WASM generated pool, schemaful codec,
JAQ-native and protobuf codec number, routed relay payload, relay wire message, client producer
link frame and client consumer stream frame targets to their oracles, each codec's value domain and
the contract boundaries they record. Its server targets share one generator of schemas and batches
over every current field type and one logical oracle that compares batches cell by cell with floats
by their bits. `just test-bolero codec-` runs the four codec targets, `just test-bolero jaq-native`
the numbers a JAQ program and its native formats carry, and `just test-bolero client-producer-link`
and `just test-bolero client-consumer-stream` the frames a forwarded client producer and consumer
travel in between nodes.

| `inferencer-state-snapshots` | `nervix-server` The current frame preserves every shape, F32 bit (including signed zeros, infinities and NaN payloads), branch presence, incarnation and revision, fits its derived footprint and refuses an insufficient section. | bounded current tensor frames and F32 bit patterns, v14 | 128 | 512 bytes |
| `inferencer-state-snapshots-malformed` | `nervix-server` Bounded arbitrary and damaged current frames fail with a typed error or preserve complete values through canonical reencoding; footprint overflow refuses. | bounded current tensor frames and F32 bit patterns, v15 | 128 | 512 bytes |
| `inferencer-native-snapshot-projection` | `nervix-server` The native tensor restore and snapshot projection preserve exact shapes and every F32 bit, including signed zeros, infinities and NaN payloads, through the production owner. | bounded current tensor frames and F32 bit patterns, v2 | 128 | 512 bytes |

## Generated Domains

The [WASM representation coverage map](https://github.com/nervix-io/nervix/blob/main/tests/wasm-representation-coverage.md)
registers protocol messages, native host conversions, SDK Arrow and snapshot conversions, archive
state descriptors and stored checkpoints. `just test-bolero wasm` selects their seventeen targets;
`just test-wasm` also builds and exercises the supported Rust and Go reference guests. The malformed
targets separately cover header lengths, offsets, vector counts, tags and invalid descriptor fields.
Shared guest-message generators live only in the `nervix-arbitrary` test harness; guests and product
libraries acquire no generator dependency. These properties preserve values and retain the existing
owners of callback, ACK, checkpoint and recovery semantics.

`nervix-arbitrary` supplies bounded vocabulary values and entropy; properties compose these into
their owning frame or Arrow representations in test code. It reads a property's bytes
as a sequence of bounded choices, so the same bytes always build the same value and a saved failure
replays exactly. It is a harness outside the layer order: it depends only on the vocabulary, and
states what Plexus can spell as a rule over values instead of calling the parser, so the vocabulary's
own properties use it without a language dependency. No product code names it.

For native client producers and consumers it draws the window a client asks for and is granted,
with counts at one, at the bound the vocabulary declares and at the largest count their type holds,
a producer's whole description, every outcome of a submitted batch with each cause it names, and
physical durations that land on zero, one nanosecond and the longest duration as often as anywhere
else. It also lists one field of every declared type, each scalar, a list of it and a fixed-length
array of such lists, across the four combinations of optional and sensitive, for a property that
must carry every type on every run.

A generator draws from one of two domains:

- **Plexus** holds the values canonical Plexus spells and reads back as themselves. The language
  properties draw from it.
- **Vocabulary** holds every value the vocabulary types hold, including states Plexus has no
  spelling for: negative, signed-zero and non-finite numeric literals, empty arrays, a `CASE`
  without a `WHEN`, casts to collection types, and the statement and Model states listed under
  [Uncovered Boundaries](#uncovered-boundaries). Stored and archived forms carry these states, so
  the archive properties draw from it.

Both domains reach every Model family, every statement form, and every expression form: integer,
float, boolean, string and null literals with their range ends, arrays, field references in every
scope, every unary and binary operator nested to a bounded depth, casts and `TRY_CAST`, `IF`, `CASE`
with and without an operand, `IN` and `BETWEEN` with their negations, the JSON value and existence
forms, and calls to built-in functions and UDFs. Every form is written in every region a statement
embeds an expression, including a call to a built-in named like a keyword that begins the next
clause, such as `max`, `right` or `replace`, and a field in the `output` or `right` scope. Routes
are generated in every shape a node family allows: transforming and set-only construction,
`INHERIT`, ordered `SET`, `FLUSH EACH` and `FLUSH IMMEDIATE`, and parametrizations declared per
route or node-wide. Each generated per-route parametrization has at least one key assignment. A name
of any kind may spell any Plexus keyword, statement and expression keywords alike, and a field, UDF
or function name inside an expression or a route construction may also hold a `-`, `~` or `.`, or
begin with a digit, which canonical Plexus writes between backticks. Names reach both length limits,
and counts reach the largest value their field holds.
Changing the shared keyword pool advances the registered domain version of every name generator
and composite consumer, including valid values later mutated for rejection checks. Raw-byte,
scalar-only and independent-alphabet domains keep their versions when their generators do not
consume that pool.
The language properties also sweep sixteen deterministic byte sequences through every Model
family, every emitter entity and every statement form on every ordinary run, so none is left to the
random cases.

The Plexus Postgres generator keeps `DO UPDATE` targets nonempty and leaves at least one `VALUES`
column outside the conflict target, as the grammar requires. The vocabulary domain also generates
updates whose target includes every mapped column, so archive equality still covers those values.

Relay capacities in both domains reach `u64::MAX` on native 64-bit targets. Archived native counts
use the vocabulary's fixed-width [count representation](./typed-states.md#archived-counts).
Dedicated count properties assert complete current-record equality at zero where permitted,
`u32::MAX + 1`, `u64::MAX`, and generated values. The public scenario **Relay capacities keep every
bit through replication and a full cluster restart** checks creation and alteration at both positive
boundaries in one-node and three-node clusters, including a follower read and full restart.

Rejection targets start from valid canonical text and edit up to three characters, inserting,
deleting or replacing delimiters, quotes, comment markers, line endings, digits and non-ASCII
characters. The result is mostly no longer Plexus and sometimes still is, so both the rejection and
the acceptance paths are exercised.

The expression-text target edits a canonical expression up to four times, deleting a character or
inserting a piece or putting one in a character's place. The pieces are whitespace and line
comments, a `.` with and without spaces beside it, exponent letters, digits and a minus, statement
punctuation an expression never reads, and keywords only an expression reserves beside ones it reads
as names. It asserts that every entry point agrees on the result: a subscription's `WHERE`, the
standalone expression reader, a one-element expression list and a route construction's `WHERE` read
it as the same expression, or none of them reads it as one.

## Uncovered Boundaries

The generated domains exclude states whose representation is not lossless. Each exclusion is a
recorded boundary, not a claim:

- Canonical Plexus writes a negative literal, `-0.0` included, as `-` applied to its magnitude, and
  reads it back that way. NaN and the infinities have no spelling, and rendering them fails with a
  typed error. The Plexus domain therefore holds only non-negative finite literals.
- Outside an expression or a route construction, a generated name is one lower-case ASCII
  identifier, because canonical Plexus writes a name holding a `-`, `~` or `.`, or beginning with a
  digit, between backticks only inside one. The name properties cover the whole name rule on each
  name type directly. In the Plexus domain a relay is never named `message` or `branch`, and a
  placement member is never named like an `ALTER` operation keyword, because Plexus reads those words
  there as its own.
- `DROP` has no form for branches, generators, hash maps, signaling protocols, WASM processors or
  window processors, an HTTP emitter has no `BATCH` clause, a correlator's filter has no
  spelling, and a Postgres `ON CONFLICT DO UPDATE` whose target names every mapped column is
  rejected, because it leaves no column to update. Only the vocabulary domain generates those
  states, for the archive properties.
- A time rate's text, JSON and archived forms keep every bit. The workspace builds `serde_json`
  with `float_roundtrip`, which reads a decimal as the float nearest to it; its default reader is
  best-effort and lands one unit in the last place away for a tenth to a quarter of the decimals
  that computed floats print as.

## Behavioral Properties

Registered properties also hold behavioral contracts against independent references:

- **Operation sequences.** `relay-channel-operations` uses an independent queue of requested
  reservations and an ordered list with an unread set per item. It checks typed send results,
  each read and the exact charge. Round trips compare every retained item and reader position,
  then continue on the rebuilt channel. The corpus includes a live shrink with queued requests
  and a round trip with readers at different positions.
  `deduplicator-keyspace-admission` admits batches to a deduplicator's keyspace whose rows hold a
  key, null parts included, or none because a part could not be computed, and checks every
  decision against a reference of the deduplication contract and against a keyspace that never
  saw the rows without a key.
  `expiry-map-operations` drives the expiry map with weighted operation
  sequences against an `IndexMap` model and a ledger that counts every stored value's drops. Miri
  runs the same property through `just test-expiry-map-miri`, which lifts Miri's isolation so
  Bolero reads its checked-in corpus, with four random cases of at most 512 input bytes; every step
  still runs and checks its own answer, and the complete state is compared every sixteenth step and
  at the end. Mutation testing runs the property in every mutant through
  `just test-expiry-map-mutants`. `connector-confirmation-window` publishes generated hand-overs,
  refusals, pauses and scripted broker answers through the brokered emitter confirmation window on a
  paused clock, and compares the instant the publish ends, the answers the window holds after each
  hand-over, the records it settles and the failure that ends it with a reference model of the
  documented window rule computed in whole milliseconds, a publish whose driver gives up its
  records on a failure included.
  `correlator-arrivals` settles generated arrivals on both sides of a correlator through the
  correlator's own settling of a comparison, with scripted comparison answers, and compares both
  sides' waiting records after every arrival with an independent reference of their identities in
  order, every paired, acknowledged and failed record's acknowledgement included.
- **Numeric references.** The decimal rounding kernels are compared with the exact decimal
  expansion of each value and with a 128-bit integer reference. That a value holding no more
  fractional digits than the count is its own rounding is checked apart from the rounded results.
  `approx-into-exact` holds the lossless round trips, and `approx-into-rounding` compares every
  rounding and truncating conversion with a bit-level IEEE 754 reference: round to nearest, ties to
  even, and an infinity past the largest finite value, so `u128::MAX` narrows to an `F32` infinity.
- **Kernel differentials.** SIMD targets compare every level the host supports, the baseline and
  the forced scalar fallback with a complete scalar oracle, tails, offsets and unused bits included.
  `vm-list-conversions` compares every list conversion with scalar conversion of each row's elements,
  converted row by row apart from the batch the list kernel converts at once, and
  `vm-list-conversion-lengths` checks the length rule of a `VEC` that becomes an `ARRAY`.
  `vm-list-range` compares the items a compiled `list_range` call returns with a reference that
  takes them from the generated rows, apart from the kernel's index `take`.
  A compensated float sum is checked against an exact sum of Shewchuk partials within the bound of
  compensated summation, because the window contract promises no bit equality across run partitions.
- **Conversion references.** `vm-conversion-integers` and `vm-conversion-floats` compare every
  `CAST` between numbers, `BOOL` and `DATETIME` with exact references: 128-bit integers, the
  integer a whole float is computed from its bits, and the closest `F32` `lexical-core` reads from
  the exact decimal expansion of an `F64`. The text readers are compared with readers written
  apart from them: digits accumulated one at a time, the standard library's reader for floats, a
  lowercase comparison for `BOOL`, and the count of nanoseconds computed from an RFC 3339 text's
  parts, each behind an independent pattern of the accepted text, which
  `vm-conversion-malformed-text` uses to check that no other text reads.
- **JSON rendering.** `columnar-json-rows` renders generated logical values on its own: strings
  through `serde_json`, bytes through a reference base64 encoder or octet escaping, instants as RFC
  3339, and a duration in its field's form without the writer's conversions, as ISO 8601 text built
  from its parts, as a whole number rounded in 128-bit integers, or as the float correctly rounded
  decimal parsing gives, which its exact decimal expansion must read back. A float must be a JSON
  number of at most its type's significant digits that reads back to its exact bits; its exponent's
  spelling is the writer's, which writes `1e172` where `serde_json` writes `1e+172`. A row the writer
  must refuse is expected by the field, the row and the reason of its first refused value, inside
  lists too. A deterministic sweep beside the property holds every form of a duration column, in
  every column shape, to the same reference.
- **Encoded sizes.** The bounded writer, codec row and container encodings, emitter subdivision and
  packing, row request division, row preparations, retained retry payloads, SQS records and batch
  requests, MQTT PUBLISH packets and Postgres inserts are checked against the final bytes, framing,
  headers and escaping included where the size contract includes them. Generated measures grow and
  shrink with a candidate, so no property assumes that a larger candidate encodes larger.

Lifecycle, acknowledgement and cancellation races keep their production-owner Shuttle checks.
Kafka, NATS and Pulsar enforce their size limits inside their client libraries, and the MySQL,
MongoDB, ClickHouse and OTEL measures share the division rule while their own measurements keep
example tests.

## Commands And Enforcement

Server properties embed the real web console assets. The Bolero recipes build them before
discovery, requiring Trunk and the repository Rust toolchain's `wasm32-unknown-unknown` target.
The randomized CI job and retained disabled sanitizer configuration install those prerequisites.
Asset builds stage Trunk's complete output and preserve byte-identical published files, including
their timestamps, so preparing assets again keeps the native server's compiled artifacts reusable.

On a shared host, a cold sanitizer build can exceed the runner's build deadline.
`just prepare-bolero <id>` prepares one exact registered target through the same instrumented
build path that runs its campaigns. `just prepare-archive-counts-fuzz` uses that command for the
declared server library shared by the registry and window count properties. Run either as
`just sized <recipe>`, so the [sizing owner](./build-and-test-parallelism.md) admits each of its
Cargo invocations and sizes its compilers from the machine.
Then run the registered campaigns with `just fuzz`. Preparation records its own build log and
metadata with a 7,200-second compilation deadline; it does not count as a completed fuzz campaign.
An expected sanitizer or randomized skip contributes no execution or coverage evidence. The Check
workflow's validation job and the Bolero randomized job retain their separate scopes and limits.
Check calls the reusable Bolero workflow with its exact tested SHA, event and label snapshot.
Manual Bolero runs execute randomized checks and record a deliberate sanitizer skip.

### Documentation-only Selection

Before starting ordinary suites, Check's `test-selection` job proves which source it selects for.
Its checkout must be the commit the event tests: a merge whose first parent is its base and whose
second parent is the event's exact head. The event and the tested merge need not name the same base.
GitHub records a pull request's base as its base branch's tip when the pull request opens, and moves
it forward only to the newest base commit that a later head merges, while it builds the tested merge
on the base branch's tip whenever the head changes. A push made after the base branch advanced,
whose head does not merge the newest base, therefore tests a merge whose base is newer than the one
its event names, and label events that follow name the same recorded base.

Selection accepts the tested base when it is the event's base, or when the event's base is one of
its ancestors. The checkout holds only the tested merge and its parents, so to decide the second
case selection fetches the tested base's complete history as commits, without trees or file
contents, and then answers from that local history alone. When the tested base is the event's own
base, it fetches nothing. A checkout that is not the tested merge, a tested commit that does not
merge the event's exact head into one base, an event base that the tested base does not descend
from, such as a newer base or one from another branch, and a failed history fetch all fail
selection, so none of them can authorize an exclusion.

Selection then reads every changed path between the tested base and the tested merge: what the
merge changes on the base it was tested against, never the base branch's own advance. Rename
detection is disabled so deleting or moving product code into a prose location still requires
execution. Only `AGENTS.md`, `README.md`, Markdown under `docs/`, and Markdown under
`.agents/skills/` qualify for the documentation-only exclusion. An empty diff, code, tests, build
configuration, workflow definitions, scripts and unknown paths require suites; `no-docker` supplies
no evidence about this choice.

A verified documentation-only selection excludes the ordinary tests, scenarios, extra tests,
diagnostic evidence and their coverage aggregation. It excludes the entire reusable Bolero call
unless the event carries `bolero-random` or `fuzz`. Validation, the script tests of the `checks`
job and the conventional PR title check remain independent and mandatory. Label-selected mode
checks remain selected by their labels; `bolero-random` still requires the ordinary properties and
`fuzz` the complete sanitizer inventory even for documentation. Label addition and removal compute
a fresh selection from that event's label snapshot.

The `ci-test-selection` artifact records run, attempt, job, event and action, the tested merge, the
event's base, the tested base and the head, every changed path, labels and each ordinary/Bolero
requirement. Two different bases record an advance that selection proved. Its `selected` verdict
records a source decision, never successful property execution or coverage. Actual job conclusions
remain in the workflow run. The reusable workflow's `bolero-selection` record is produced only
after all of its required execution succeeds; failed, cancelled, skipped or missing required
producers still fail its gate.

A rerun of `test-selection` reads the original event and tested merge and proves the same ancestry,
so it reaches the same selection after the base branch advances again. A validation-only rerun uses
the original event and tested commit. Its ordinary producer selection remains in the caller, outside
the reusable workflow's `always()` gate, so deliberate non-code exclusion never becomes a cancelled
property campaign to excuse. Historical attempts retain their actual cancellations; this policy does
not turn an interrupted required campaign into success. `just test-ci-selection` exercises source
identity, advanced, stale and tampered bases, stale heads, other merges, shallow checkouts, mixed
changes, renames, label events, reruns and strict gates; `just coverage-ci-selection` measures that
Python contract without launching product campaigns. Selection does not claim a model-checker or
public Cucumber result.

The selection tests keep Git maintenance in the foreground in every temporary repository,
including the bare origin and shallow checkouts. Those repository-local settings also cover
selection's history fetches and the origin's receive process, so waiting for each Git command
finishes its writers before temporary-directory cleanup. A regression forces commit-graph
maintenance and uses Git's process trace to check that it never detaches; cleanup errors remain
test failures.

### Sanitizer Shards

A single job running every sanitizer campaign outgrew its limit as the inventory grew. With all
159 targets it took 209 to 258 minutes: discovery took 27 of them, the two server sanitizer builds
with one Cargo build job 42, and the campaigns 132. CI therefore divides the inventory into shards
that run in parallel, each in a job of its own:

- A harness, one package's test target with one feature set, is never split, so a shard builds
  only the harnesses it runs. The inventory's `prepared_targets` names one target of each harness
  too large for a campaign's build deadline: today the server library with its empty and `testing`
  feature sets.
- The plan deals the harnesses to the shards, the longest estimate first, each to the shard that
  holds the least estimated time. A harness's estimate is its build, 30 minutes for a prepared
  harness and 3 for any other, plus the inventory's PR duration and 15 seconds for each of its
  targets. The plan depends only on the inventory and the shard count, so every runner computes the
  same one, and `just fuzz-plan <count>` prints it.
- Each shard job discovers every registered target, prepares its own declared harnesses with the
  7,200-second preparation deadline, and runs `just coverage-bolero 30 <number>/<count>`: the runner
  tests, its share of the campaigns and the complete failure qualification. The preparation runs in
  a run of the [sizing owner](./build-and-test-parallelism.md), which admits each of its builds and
  sizes its compilers from the runner. A shard samples CPU use, steal time and used memory every
  five seconds and adds the summary to its job summary. Samples also retain guest-reported MHz,
  UTC and CPU/memory/I/O pressure. Every build step first records the shared short CPU, memory
  access and filesystem calibration, with JSON and Markdown artifacts. The
  [runner diagnostics contract](integration-test-lifecycle.md) owns its bounds, units and limits;
  these measurements never change campaign budgets or decide a property verdict.
- `bolero-fuzz-combined` downloads every shard's completion evidence, without the raw profiles, and
  runs `just combine-bolero-fuzz`. It accepts only shards 1 to N of one plan, from one workflow run
  and attempt at the tested revision and inventory. Each must be complete, must have run exactly its
  planned targets and must hold a complete record for each of them and a report. Together they must
  select every registered target once. The job then writes the combined record and the merged Rust
  source report.

Each shard job allows 240 minutes. At the measured 205-target revision, the three-shard plan
estimated at most 114 minutes per shard before discovery, failure qualification and uploads.
Funding 1.5 times that estimate left 69 minutes for those surrounding operations and cold-build
variation, including the separately bounded server preparation. Recompute the plan from the
current inventory with `just fuzz-plan 3`; historical estimates are not a current campaign
verdict. `bolero-gate` requires every shard and the combined proof when the PR carries `fuzz`, and
requires all of the sanitizer jobs to be skipped otherwise; it holds the randomized job to
`bolero-random` the same way. `tests/release-evidence.toml` holds a qualifying revision to the same
checks, every shard of the matrix included, and to the randomized job under its own label.

The fuzz profile uses one codegen unit, optimization level two and debug level one. The full
server package uses optimization level one and no debug output to keep its instrumented build
within the compilation budget. Both profiles retain debug assertions, overflow checks,
AddressSanitizer and libFuzzer coverage feedback. Live campaigns also use Rust source
instrumentation; ordinary and release builds retain their own settings.

An instrumented build has a 1,800-second deadline. On a loaded development host,
`BOLERO_BUILD_TIMEOUT_SECONDS=7200 just fuzz <id> 30` grants compilation more time. The override
must be a positive integer and affects only compilation; the inventory's case limit and the
requested campaign duration remain enforced. CI uses the default deadline. The runner prints the
effective compilation deadline alongside the build command and retains timeout evidence.

The campaign process has a deadline of its requested duration plus the greater of 30 seconds
and three case timeouts. The runner passes `-print_funcs=0` to libFuzzer for preparation,
campaigns, minimization and failure qualification. This disables the `NEW_FUNC` progress
messages that otherwise start expensive symbolization on large sanitizer binaries. Crash
reports and exact replay retain symbolization where a symbolizer is available; sanitizer CI
exposes its installed LLVM symbolizer under the executable name libFuzzer discovers.

Ordinary execution prepares each selected package, harness and exact feature set once with
`cargo test --no-run`, under a separate 1,800-second compilation deadline. Discovery can require
the union of a package's features; its binary does not prepare a target with a different declared
feature set. Each property still has a 240-second execution bound and must complete its exact
randomized iteration count and replay every checked-in corpus input. A failed preparation ends
the run before that harness executes any property. The randomized CI job reserves 90 minutes for
discovery, the declared feature builds and every registered target. Run 39649567371 took 47m10s;
1.5 times that measurement is 70m45s, leaving more than 19 minutes for publication and further
runner variation.

The root `rust-toolchain.toml` and `tools/nervix-lint/rust-toolchain.toml` declare `llvm-tools` for
their respective compilers. The sanitizer nightly installs its own `llvm-tools`; coverage export
uses the `llvm-profdata` and `llvm-cov` belonging to the compiler that produced each raw profile.
Neither a system LLVM binary nor another toolchain's raw profile can substitute. Every Rust build,
including doctests and sanitizer preparation, retains the configured kache wrapper.

Install the dated sanitizer nightly named in the inventory and the pinned CLI. Server properties
also require the native server build dependencies, including `protoc` for the Pulsar driver;
both ordinary and sanitizer CI jobs install the Protocol Buffers compiler, Trunk and the browser
target. Every compiled Bolero recipe builds the embedded web console before discovering the server
properties, using the same configured compiler wrapper as the product build.

```bash
rustup toolchain install nightly-2026-11-21 --profile minimal --component llvm-tools
just install-cargo-bolero
just help
just fuzz-list
just test-bolero
just test-bolero plexus-model
just build-bolero
just fuzz plexus-model 30
just fuzz-all 30
just fuzz-plan 3
just fuzz-all 30 2/3
just prepare-bolero-shard 1/3
just coverage-bolero 30
just qualify-bolero
just fuzz-replay plexus-model <saved-input>
just fuzz-replay-sanitizer plexus-model <saved-input>
just fuzz-reduce plexus-model <saved-input>
just combine-bolero-fuzz <shard-evidence> <output>
```

`just validate-bolero` compares the inventory with all workspace packages declaring
Bolero, scans their property macros within each owning Cargo package, and queries compiled targets
through filtered library and integration-test discovery with the inventory's declared features.
Source scanning stops at nested Cargo manifests and excludes Cargo build output; an authored module
named `target` remains part of its package. A property macro belongs to the innermost function
whose body holds it, read without comments and literal contents, so a helper function nested
before the macro is not taken for the property. It rejects missing, unregistered, duplicate,
ignored and zero-selected targets, plus
corpus paths different from Bolero's actual work directory. Discovery executes only
`bolero_` tests of the registered library and integration-test targets under Bolero's selection
mode; it cannot start the server's scenario harness. It reports discovered, selected, executed and
completed counts.
`just validate` and `just validate-ci` do not run Bolero checks. Bolero commands perform discovery
before their selected action, and the Bolero CI jobs own this check: the randomized job before its
properties and every sanitizer shard before its campaigns. A pull request carrying neither
`bolero-random` nor `fuzz` therefore runs no inventory check in CI. The inventory includes
server-owned Arrow properties, so Bolero recipes prepare the web console assets the server library
embeds through `just bolero-deps`. This compiles assets only; it starts no live service. Both Bolero
CI jobs install Trunk, the browser Rust target and native server build dependencies before compiled
discovery.
Console builds stage the complete real Trunk output and publish only changed assets. Identical
assets retain their file identity and timestamps, so repeated preparation preserves an already
instrumented server build; failed builds leave the published assets intact.

`just test-bolero` requires the configured randomized-case count and checked-in corpus replay for
every selected property, checking Bolero's reported input counts. `just build-bolero` compiles every
ordinary harness the same selection runs, as `just test-bolero` builds it, and runs no property; the
randomized CI job builds this way first and publishes its kache cache before the properties run, so
a run that fails or reaches the job's time limit keeps what its build stored. Fuzz runs use real
libFuzzer coverage with AddressSanitizer, bounded input length and per-case timeout. The fuzz
profile enables optimization, debug information, debug assertions and overflow checks. Builds use
the pinned nightly and keep the configured kache wrapper. Modeled execution features are excluded;
Loom, Shuttle and Turmoil remain independent build invocations. The server package uses the current
profile's lighter optimization and omits debug output for its single codegen unit; sanitizer
instrumentation, coverage, debug assertions and overflow checks remain enabled. The pinned
cargo-bolero CLI does not expose a Cargo test-harness selector. Each instrumented build therefore
records a run-local Rustup adapter that forwards the declared `--lib`, `--bin` or `--test` selector
to its Cargo test calls and forwards toolchain/version queries unchanged. It preserves the
toolchain, features, sanitizer flags and compiler wrapper. Library properties compile and execute
only their registered harness; they do not compile or invoke the server's Cucumber executable. The
adapter selects the pinned compiler through `scripts/bolero_rustc.py`, still beneath the configured
kache wrapper. For `proc-macro2` with `span-locations`, that compiler adapter removes only its
generic `cfg(fuzzing)`: the dependency otherwise deliberately replaces source locations with zero,
violating the source parser's contract and collapsing distinct findings. Sanitizer, coverage and
libFuzzer flags remain intact, and every other crate keeps its configuration. The adapter's content
digest separates build directories. The source-location property and saved regression corpus assert
the same exact locations in ordinary and sanitizer execution. On a shared host, a cold server build
can exceed the campaign runner's 30-minute compilation limit. `just prepare-bolero <id>` prepares
that same pinned, scoped sanitizer build with a two-hour limit and retains its log and preparation
metadata. It does not run a campaign or record fuzz completion. `just prepare-archive-counts-fuzz`
uses this shared path for the declared registry library harness. `just prepare-bolero-shard
<number>/<count>` prepares the declared harnesses one shard runs, as each CI shard does before its
campaigns. The target must subsequently pass `just fuzz <id>` with the ordinary build and case
limits; CI campaigns continue to use that bounded runner.

PR CI calls the permitted randomized/corpus job with `bolero-random`. Sanitizer libFuzzer
execution is disabled for every trigger under the temporary policy. Its retained job configuration
allocates 30 seconds of engine time per target. Every job uses the native
[CI linker](./developing-nervix.md#validation-and-tests), including sanitizer builds that supply
their own compiler flags. Adding or removing a label reevaluates the jobs, and a push to a labeled
PR runs them again. Manual workflow runs execute the ordinary properties. Job limits
reserve additional time for compilation, artifacts and cleanup. A cache may seed a campaign but
cannot skip a target or replace checked-in regressions. An empty selection, timeout, engine
failure, sanitizer finding or property failure fails the job.

The disabled sanitizer job retains its inventory discovery, checked-in corpus, source coverage
collection and failure qualification. A `fuzz` label cannot enable it; see
[CI labels](./developing-nervix.md#ci-labels). A pull request whose
diff requires the ordinary suites runs each product property there as an ordinary Rust test that
replays its checked-in corpus, whatever its labels; the five `typed-*` properties of the separate
`tools/nervix-lint` workspace run as ordinary tests in `just test-typed-ratchet`, which CI runs for a
pull request labeled `extra-compiler`. The randomized job adds the run of each harness with its
exact declared features and the check that every property ran the inventory's case count and
replayed its whole corpus. Label a pull request `bolero-random` only when its task requires
that run, such as a change to the randomized run itself, its runner or its job, or a release
qualification, whose register requires it. A new or changed target is checked locally with
`just test-bolero <id>`; record the sanitizer CI qualification gap while the temporary ban applies.

Each fuzz run retains its corpus, crashes, log and metadata with revision, target, domain version,
toolchain, features, flags, result and exact-input reproduction commands. Retain failure
inputs before cleanup. `fuzz-replay` stages saved bytes in the target's actual crash
directory and runs the ordinary assertion with zero randomized cases. A sanitizer finding passes
there, because only the instrumented build detects it: `fuzz-replay-sanitizer` builds the target's
instrumented harness and runs the exact saved bytes once, and a run's metadata records both
commands. `fuzz-reduce` uses libFuzzer crash minimization, verifies that the minimized bytes still
fail the instrumented target and records whether the ordinary assertion fails on them as well.
A saved input inside a run directory replays only while it matches the digest its run's metadata
holds. A missing, unreadable or foreign record, or changed bytes, is a corrupt replay record and
is refused; a copy outside the run directories carries no record and replays as given.
A random seed reproduces one generated case, not an entire entropy-driven campaign.

`just qualify-bolero` proves that every way a run must fail does fail, and keeps a
`qualification.json` naming each case, its requirement, what it observed and its evidence:

- A property mismatch fails the campaign and saves its input, which then minimizes and replays.
- An AddressSanitizer heap-buffer-overflow fails the campaign with its report, and the
  instrumented replay of the saved input reproduces it.
- A case past its timeout, an engine that cannot start and a campaign naming no compiled target
  fail.
- Compiled discovery of generated packages accepts an exact registration and fails on an ignored,
  an unregistered and a missing property.
- A filter, a shard plan or a campaign that would run nothing fails.
- An input that differs from its run record, and one whose record cannot be read, are refused.

The deliberately failing targets live in the standalone `tests/bolero-qualification` package,
outside the workspace and the inventory. The disabled CI shard configuration retains this qualification before its campaigns. No current
CI qualification is claimed while execution is prohibited.

## Live Rust Source Coverage

`just fuzz <id> <seconds>` and `just fuzz-all <seconds>` collect Rust source coverage from the
inputs the live libFuzzer process executes, including candidates it discards from its retained
corpus. `just coverage-bolero <seconds>` runs the command/artifact tests, all live campaigns and
failure qualification while collecting the separate Python runner report. It does not rerun the
randomized producer, which CI runs as a job of its own when `bolero-random` requests it.

Every cargo-bolero invocation, the failure qualification's included, inherits the caller's
`RUSTFLAGS` followed by the pinned nightly's own compiler flags
([Pinned Toolchain](./architecture-enforcement.md#pinned-toolchain)), which cargo-bolero appends to
its sanitizer flags, and each run's record under `target/bolero/runs` keeps them. The shared build
path adds `-C instrument-coverage` after them, retaining the pinned nightly, assertions,
optimization settings, case/input limits and kache wrapper.
Encoded Cargo flags are rejected because they would override cargo-bolero's sanitizer flags.
Preparation and the zero-run build probe discard their counters. Ordinary discovery, exact replay
and deliberate failure qualification also discard counters; they cannot enter a product campaign
report or mix stable profiles with nightly profiles.

Each invocation allocates a fresh
`target/native-coverage/bolero-fuzz/fuzz/<nightly>/<attempt>/` directory; a shard's attempt name
ends in `-shard-<number>-of-<count>`, and its record names the shard and the digest of its plan.
Each selected target
has its own `targets/<id>/` directory there, with `profiles/%p-%m.profraw`, `executions.jsonl`,
`lcov.info`, `export.log` and `completion.json`. The runner records the exact executable returned
by the hashed fuzz build and its Cargo fingerprint, effective compiler flags and profile settings.
It holds the fuzz build directory through execution and export, so another collector cannot
replace those objects. The shared native exporter matches profile binary IDs to retained
executables and any required child objects, using the producing nightly's own `llvm-profdata`
and `llvm-cov`. Missing objects, absent counters and unreadable or mixed-format profiles fail
collection. LCOV paths are repository-relative; dependency, generated and harness files follow
the native collector's exclusion policy. Tests inline in an included source file retain that
file's attribution.

A successful target has a `complete` record only after a successful engine exit with nonzero
completed inputs and a successful source export. The aggregate report beside the invocation's
completion record is complete only after all selected registered targets complete. The record
retains the inventory digest and exact entries, selection and discovered/executed/completed
counts, revision and whether it was modified, compiler/LLVM identity, workflow run and attempt,
event and labels, campaign limits, input throughput and source attribution. Each target's record
also identifies the checked-in corpus the campaign started from, by its input count and a digest
of every seed's name and content. A focused invocation or a shard states its selection and never
claims the rest of the inventory ran; only the combined record of every shard does.

A crash, abort, deadline or interrupt stays failed or interrupted even if it left some counters.
The runner retains its original corpus, crash input, logs and incomplete evidence; it does not
export those counters as a successful campaign. Failure minimization and exact replay remain
independent qualification, with their original failure retained. No corpus replay substitutes for
the live measurement.

Each CI shard publishes `coverage-bolero-fuzz-<number>` with its live campaign reports, records
and raw profiles, `bolero-fuzz-evidence-<number>` with its records and aggregate report but no
profiles or per-target reports, `bolero-runs-<number>` for corpus/crash and qualification artifacts with the Python
runner report as `python.lcov`, and `runner-load-bolero-fuzz-<number>` with its CPU and memory
samples. `coverage-bolero-fuzz` holds the combined record and the merged report, which sums the
shards' line, function and branch counters because they ran disjoint campaigns, and
`bolero-selection` the gate's exact producer verdicts, including deliberate skips. Fuzz reports
remain separate from ordinary workspace coverage and its CRAP report. A sanitizer skip publishes no
fuzz coverage artifact.

Check's `coverage-full` job reads both artifacts. For a pull request carrying `fuzz`, it requires
the gate's successful sanitizer verdicts and the combined campaign of this run's shards over every
target of the tested inventory, and adds the campaign's lines to the
[full workspace union](./coverage-reports.md#the-full-workspace-union). Without `fuzz`, it requires
the recorded deliberate skip and refuses any fuzz report. It holds the randomized verdict to
`bolero-random` the same way: success when the label requests the job, and the recorded deliberate
skip otherwise.

## Adding A Target

Put the Bolero test beside its production owner, name it `bolero_...`, bound iterations
and input length, and assert the complete current-value contract. Register the package, full
test name, source, domain version, features, corpus, budgets and invariant in the inventory.
A property that calls an API behind a feature of its package is gated on that feature with
`#[cfg(feature = ...)]` on its module or test, and registers it: a build of the package without
the feature still compiles its other tests, and the Bolero runs build the property with its
registered features. `models-arrow-types` and `models-otel-mappings` need the `arrow` feature of
`nervix-models`.
Check in current-domain seeds, run `just validate-bolero`,
`just test-bolero <id>` and `just fuzz <id> 30`, then run
`just validate`. Both CI jobs include the target in the same change; the shard plan places it with
its harness, or deals a new harness to a shard, so a target needs no shard assignment. Label the
pull request `fuzz`, so CI discovers the inventory and runs the target's campaign; `bolero-random`
is added only when the task requires the ordinary randomized run as well. A new harness
whose sanitizer build exceeds a campaign's build deadline joins `prepared_targets`. A public product
bug found this way first gets a failing focused reproducer and affected public Cucumber scenario
before its fix.

The JVM targets require JDK 21 or later. Their runner first builds the production jar and Java
fixtures with `just build-client-jvm-tests`. Each process embeds one JVM and registers that
harness's checked native method table before making Java calls, so sanitizer and ordinary tests
exercise the current JNI implementation rather than the jar's separately compiled library.
The Java properties keep complete field/type/flag/order and column-byte oracles; no invalid-input
filtering supplies a passing case. JNI artifact paths stay below `target/client-conformance/java`.

The Ruby targets require CRuby 3.3+ development headers and shared library. Each integration-test
executable owns one embedded interpreter and registers the current Rust binding before calling
its complete Ruby oracle; no separately loaded extension supplies the implementation. These two
bounded properties target the large scalar-bit and nested-shape domains that fixed examples do
not exhaust. Their normal test budget is 256 cases per target; focused evidence records the seed.

The credential targets check complete stored values and reject unbounded work before cryptography.

| Target | Owner and invariant | Domain | Cases | Input bound |
| --- | --- | --- | --- | --- |
| `password-credentials` | `nervix-models` complete archive and JSON credential equality | current PBKDF2-HMAC-SHA-512 profile, every cost from the module's 1,000-iteration floor to the bound, every salt and digest byte, v2 | 256 | 128 bytes |
| `password-credentials-malformed` | `nervix-models` refuses invalid work before cryptography | zero, below-floor, above-bound and maximum-integer costs in current JSON and archives, v2 | 256 | 128 bytes |
| `client-ffi-seed-urls` | `nervix-client-ffi` Every bounded host seed URL is parsed or refused without changing earlier options, and an accepted URL is owned independently of the caller's buffer. | bounded current values and boundary/Unicode inputs, v1 | 256 | 128 bytes |
| `client-wire-entity-labels` | `nervix-client-wire` Current committed and staged label inspections preserve every typed owner identity, exact ordered map, every revision bit and captured committed policy through command outcomes; malformed current maps are refused. | bounded current values and boundary/Unicode inputs, Model, domain, resource and user identities, v11 | 256 | 128 bytes |
| `client-wire-node-inspection` | `nervix-client-wire` typed node inspection round trip inside the command outcome | zero to three ordered rows with every membership flag, missing and present verdicts with a full-width run, time and term, missing and present records, full-width revision and capacities, detected values, reasons and tags, held memory absent, reported with a full-width total and any lines in any order, or unavailable with any reason text, v21 | 256 | 512 bytes |
| `client-wire-command-reports` | `nervix-client-wire` complete drop report and stop report round trip inside the command outcome, beside each other or alone; hand-built tables out of their declared order, with a repeated entry, a cut of nothing or an undeclared value are refused | zero to three dropped entities of any kind with up to three discarded kinds and full-width counts, zero to three unreported nodes, every ending and enforcing request, zero to three reported or unreported nodes with cuts of up to three entities in up to three kinds each, v7 | 256 | 512 bytes |
| `vm-node-tags` | `nervix-vm` literal tag comparison and null testing select the expected original rows without errors | bounded tag keys and exact printable values with matching, unequal and absent rows in rotated positions, v2 | 256 | 128 bytes |
