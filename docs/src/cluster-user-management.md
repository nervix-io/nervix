# Cluster User Management

*Plexus, the Nervix graph definition language.*

Nervix maintains one cluster-wide persistent user directory inside consensus. Every authenticated
account has full administrative authority across every domain in the cluster, including managing
other accounts. Separate logins give each operator or program its own password, identity, and
revocation boundary without isolating administrators from one another or adding roles,
relationship-based access control, per-domain accounts, or external identity providers.

This chapter is the architecture reference for cluster user management: how the directory is
owned across layers, how login names stay separate from immutable account identities, how
credentials are derived, verified, redacted, and revoked across every listener, how in-flight
work and backups behave, and what the FIPS 140-3 claim covers and does not cover.

[Cluster Users](./cluster-users.md) owns the operator-facing walkthrough, exact Plexus syntax and
outputs, CLI and web console actions, and operational procedures. Where this chapter meets
another boundary, that chapter keeps its own contract:
[Cryptography](./cryptography.md#password-credentials) for the AWS-LC password boundary and
profile, [Client Session Protocol](./client-session-protocol.md#cluster-user-inspection) and
[Client Implementation Manual](./client-implementation-manual.md#reading-cluster-users) for wire
frames and client decoding, [Entity Label Architecture](./entity-labels-architecture.md) for user
labels, [Consensus Storage And Replication](./consensus-storage-and-replication.md) for Raft
durability, [Backup And Restore Architecture](./backup-and-restore-architecture.md) for cluster
archives and restore policies, [Node Settings](./node-settings.md#password-creation-policy) for
`USER_PASSWORD_PBKDF2_ITERATIONS`, [Command Line Client](./client-tools-cli.md) and
[Web Console](./client-tools-web-console.md#managing-cluster-users) for interactive tooling, and
[External Cluster Chaos](./cluster-chaos.md) for packaged cluster scenarios.

## Core Invariants

Six rules govern cluster user management across the product:

1. **One persistent directory in consensus.** User creation, password replacement, suspension,
   re-enablement, permanent deletion, and user label edits commit through ordinary Raft under the
   current cluster membership. No separate revocation protocol, lease, heartbeat, poll, or
   all-node acknowledgement barrier exists.
2. **Immutable account identity.** A login name (`UserName`) is fixed while an account exists and
   may be reused immediately after deletion. Ownership of cluster work — command executions,
   replicated transactions, restore executions, resource upload namespaces, and active credential
   sessions — is anchored to a monotonic non-zero `u64` `UserAccountId`, never to the login name
   string. A newly created account with a reused name starts with a fresh `UserAccountId` and can
   never observe or claim the former owner's work.
3. **Single-decision bootstrap.** Initial provisioning (`InitializeUserDirectory`) commits one
   `UserDirectoryBootstrap::Initialized` transition when the directory is empty and uninitialized.
   Once initialized, startup flags or environment variables (`--initial-user-password` /
   `NERVIX_INITIAL_USER_PASSWORD`) never recreate a deleted initial account or overwrite any
   existing account on restart.
4. **Atomic publication and local session cutoff.** Each node binds every authenticated call once
   to `(UserAccountId, UserName, CredentialRevision)` through `CredentialSessions`. When consensus
   publishes an applied log range or installs a snapshot under its state-machine write lock, it
   atomically updates the user directory and revokes every local `UserAuthentication` whose
   account was removed, disabled, or advanced to a newer `CredentialRevision`.
5. **No password exposure.** Passwords never persist in consensus, archives, command execution
   records, REPL history, web console state, diagnostics, autocomplete responses, or logs.
   `SHOW CREATE USER` renders an unquoted `<redacted>` marker that the parser refuses to execute.
   No metric series carries a user name.
6. **Data-plane independence.** No graph node, execution plan, relay, connector, or data-plane
   task reads user records or pauses for a user directory change.

## Ownership By Layer

| Layer | Owner | What it owns |
| --- | --- | --- |
| Vocabulary | `nervix-models` (`user_access`, `user_inspection`, `password_credential`, `statement::user_credentials`) | `UserName`, `UserPassword` (zeroizing on drop), `PasswordCost`, `PasswordCredential`, `UserAccountId`, `UserDirectoryBootstrap`, `UserAccessStatus`, statement models (`CreateUser`, `SetUserPassword`, `SetUserAccess`, `DeleteUser`, `ShowUsers`, `ShowCurrentUser`, `DescribeUser`, `ShowCreateUser`), pure synchronous safety decisions (`decide_user_bootstrap`, `decide_user_password_change`, `decide_user_access_change`, `decide_user_deletion`, `restore_user_entry_action`), and typed `UserInspection` views with canonical text/JSON rendering. |
| Language | `nervix-plexus` (`user::mod`, `user::secret`) | Parsing and grammar-derived completion for all user write and read statements, plus grammar-driven password redaction (`redact_user_passwords`), whole-submission protection on malformed password input, and safe non-secret span mapping. |
| Engines and infrastructure | `nervix-crypto` (`password`) | Single AWS-LC PBKDF2-HMAC-SHA-512 derivation and constant-time verification boundary with 128-bit random salt, 64-byte digest, and FIPS service-indicator enforcement. |
| Engines and infrastructure | `nervix-consensus` (`lib`, `user_directory`, `credential_sessions`, `command_execution`, `transaction`, `restore`, `storage`) | Replicated `CommittedUser` records, monotonic `UserAccountId` allocation, `UserDirectoryBootstrap`, atomic `CommandExecutionEffect` application (`CreateUser`, `SetUserPassword`, `SetUserAccess`, `DeleteUser`, `EditAdministrativeLabels`), read-only directory projections (`Observer::user_directory_page`, `user_description`, `user_create_declaration`, `user_names_with_prefix`), and `CredentialSessions` publication/revocation on log apply and snapshot install. |
| Engines and infrastructure | `nervix-client-wire` (`user_inspection`, `grpc::authentication`, `schema/session.fbs`) | FlatBuffers `UserInspection` tables, `SessionEnding::AuthenticationRevoked`, Basic auth metadata helpers, and strict wire decoding/validation. |
| Engines and infrastructure | `nervix-backup` (`archive_values`, `records`, `wire`) | Cluster-archive user records carrying canonical names, `PasswordCredential`s, `UserAccessStatus`, and labels; domain archives carry no cluster users. |
| Control plane | `src/application/authentication.rs`, `authentication/pacing.rs`, `command_execution.rs`, `restore.rs` | Basic credential extraction on every transport, password profile checks before hashing, bounded execution on the password semaphore, uniform verification and padding, per-name failure pacing (`AuthenticationPacing`), single-decision startup bootstrap, authoritative command admission/execution, and user restore planning/application. |
| Edges | `src/application/user_inspection.rs`, `session/*`, `web_console.rs` | Serving `SHOW USERS` / `SHOW CURRENT USER` / `DESCRIBE USER` / `SHOW CREATE USER` within session frame and collection limits, binding every gRPC/HTTP/WebSocket call to `UserAuthentication`, cutting off revoked sessions and backpressured outbound lanes, and serving console auth/upload/download/restore routes. |
| Edges | `nervix-client`, `client-host`, `client-ffi`, `client-python`, `client-ruby`, `client-jvm`, `nervix-cli`, `nervix-web-console`, `nervix-plexus-format` | Typed `UserInspection` exposure and anchored host suites, zeroizing client credentials, history omission and diagnostic redaction, execution-reference recovery, and the browser Users panel backed by Plexus commands. |

The data plane does not appear in the table. Running graphs, connectors, relays, and branch
state never consult the user directory.

## Directory Authority And Bootstrap

### Replicated Directory State

Every cluster node's Raft state machine holds one `UserDirectory` keyed by canonical lower-case
`UserName`. Each `CommittedUser` entry carries:

- `account_id: UserAccountId` — immutable monotonic non-zero `u64` assigned at creation;
- `record: UserRecord` — canonical `UserName`, `PasswordCredential` (iteration count, 16-byte
  salt, 64-byte PBKDF2-HMAC-SHA-512 digest), `UserAccessStatus` (`Enabled` or `Disabled`), and
  `EntityLabels`;
- `credential_revision: CredentialRevision` — the Raft log revision that installed the account's
  current credential or access state;
- `credential_change` — optional metadata naming the `CommandExecutionReference` and replaced
  `CredentialRevision` of the latest password change so self-change replies can be delivered before
  closing the session.

### Single-Decision Initial Provisioning

`UserDirectoryBootstrap` starts in `Uninitialized`. When the leader initializes a fresh cluster
with the startup initial user (`default` by default, configured via `--initial-user-password` or
`NERVIX_INITIAL_USER_PASSWORD`), it proposes `ConsensusCommand::InitializeUserDirectory`. The
pure decision `decide_user_bootstrap(state, existing_user_count)` permits creation only when the
bootstrap state is `Uninitialized` **and** zero users exist. Once committed, `UserDirectoryBootstrap`
flips permanently to `Initialized`.

Subsequent node restarts, leader changes, or rolling upgrades that still pass the startup password
flag or environment variable observe `Initialized` and leave the directory untouched. Deleting or
disabling `default` therefore survives restarts and cluster upgrades without resurrecting the
initial account.

## Name Versus Account Identity

Login names are human-readable identifiers (`UserName`, canonicalized to lower case) that stay
fixed for an account's lifetime. Account identities (`UserAccountId`) are opaque, strictly
increasing non-zero `u64` values allocated by consensus (`UserAccountId::next` refuses exhaustion
at `u64::MAX`).

When `DELETE USER sam;` commits:

1. Consensus removes `sam`, its `PasswordCredential`, and its `EntityLabels` from `UserDirectory`
   in one write.
2. Any later `CREATE USER sam WITH PASSWORD '...';` succeeds immediately and receives a new,
   strictly greater `UserAccountId`.
3. Every retained ownership anchor in consensus and on nodes compares `UserAccountId`:
   - `CommandExecution` records (outcome recovery and retry conflict checks);
   - `ReplicatedTransaction` records (attach, append, commit, revert, tombstone inspection);
   - `RestoreExecution` records (progress and retained outcomes);
   - `ResourceUploadKey` namespaces (in-flight and completed uploads);
   - `BackupDownload` archive retention ownership (`NotOwner` refusal for any other `UserAccountId`);
   - `CredentialSessions` local invalidation slots.

Reusing a deleted name never recovers the former account's sessions, open transactions, retained
command outcomes, backup downloads, restores, or uploads. Repeating an exact `DELETE USER`
execution reference returns its retained outcome and never targets a later replacement account
because the admitted command binds `expected_target: Option<UserAccountId>`.

## Authoritative Decisions And Idempotency

All user writes (`CREATE [IF NOT EXISTS] USER`, `ALTER USER ... SET PASSWORD`, `ALTER USER ...
DISABLE | ENABLE`, `DELETE USER`, `SET LABELS ON USER`) are cluster-scoped standalone
administrative commands outside domain transactions. They commit through `AdmitCommandExecution`
with a caller-supplied UUIDv7 `CommandExecutionReference`:

1. **Pre-admission validation.** Password profile bounds (15 Unicode code points through 128 UTF-8
   bytes) and label limits are checked before any PBKDF2 work or Raft proposal. `CREATE USER` and
   `ALTER USER ... SET PASSWORD` capture `USER_PASSWORD_PBKDF2_ITERATIONS` once at admission and
   derive the `PasswordCredential` behind the node's password semaphore.
2. **Ordered synchronous decisions at commit.** When Raft applies the command, consensus rechecks
   both the submitting actor and the intended target against the committed directory using pure
   functions in `crates/models/src/user_access.rs`:
   - `decide_user_password_change`: verifies actor exists, is `Enabled`, and still holds
     `authenticated_at`; verifies target exists and matches `expected_target`; allows self-change
     or changing another account (even a disabled target, which stays `Disabled`).
   - `decide_user_access_change`: checks actor validity, target identity, `SelfTarget` (no user
     may disable themselves, regardless of letter case), `Unchanged` (repeating the current status
     succeeds without advancing `CredentialRevision` or ending sessions), and `LastEnabledUser`
     (disabling an enabled account must leave at least one enabled account).
   - `decide_user_deletion`: checks actor validity, target identity, `SelfTarget` (no user may
     delete themselves), and `LastEnabledUser` (deleting an enabled account must leave at least one
     enabled account; deleting a disabled account succeeds even when only one enabled account
     remains).
3. **Atomic refusal and retry safety.** Refusals are recorded with the execution reference before
   any directory mutation. Because conflicting concurrent mutations serialize through Raft, two
   administrators cannot simultaneously disable or delete each other to leave zero enabled users.
   Retrying the same `CommandExecutionReference` with the same owner, domain selection, and
   semantic payload returns the recorded outcome without re-applying the effect; reusing a
   reference with a different command, password argument, owner, or selected domain returns a
   conflict refusal.

Read statements (`SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER`, `SHOW CREATE USER`,
`SHOW LABELS ON USER`) run on any ready node without selecting a domain and beside an attached
transaction without altering its state. Each projection (`crates/consensus/src/user_directory.rs`)
reads one consistent applied state publication under the state-machine read lock without cloning
password credentials. `SHOW USERS` enforces session collection and frame byte bounds via binary
search (`src/application/user_inspection.rs`), returning `next_after` to resume keyset paging;
an oversized single-user `DESCRIBE USER` or `SHOW CREATE USER` reply is refused whole with
`UserInspectionRefusal::ReplyTooLarge`.

## Credential Lifetime, Authentication And Admission

### Password Profile And Bounded Execution

Bootstrap, `CREATE USER`, and `ALTER USER ... SET PASSWORD` all use the same AWS-LC
PBKDF2-HMAC-SHA-512 profile in `nervix_crypto::password` (see
[Cryptography → Password Credentials](./cryptography.md#password-credentials)):

- **Length:** at least 15 Unicode code points and at most 128 UTF-8 bytes;
- **Salt and digest:** fresh 128-bit CSPRNG salt and 64-byte output per derived credential;
- **Iterations:** committed `USER_PASSWORD_PBKDF2_ITERATIONS` (default 210,000; valid range
  1,000 through 1,000,000), captured once at admission; changing the cluster parameter preserves
  existing credentials and retains the highest admitted verification cost for uniform work;
- **Bounded work:** every derivation and verification runs behind the node's single-permit
  password semaphore (`CpuSemaphore`) with a 64-byte working-memory charge.

### Uniform Verification And Failure Pacing

Every unauthenticated sign-in attempt passes through `src/application/authentication.rs`:

- An out-of-profile password or malformed Basic header is refused before any PBKDF2 computation.
- An in-profile attempt for a missing user, invalid user name, disabled user, or wrong password
  runs the same PBKDF2 verification work (using a dummy credential when needed) and per-name
  failure pacing (`AuthenticationPacing` in `src/application/authentication/pacing.rs`), shared
  across gRPC and console transports on that node.
- Unauthenticated callers always receive one generic refusal (`UNAUTHENTICATED` / HTTP `401` with
  `WWW-Authenticate: Basic realm="Nervix"`) that never reveals whether the account exists or is
  disabled. When the password semaphore cannot admit work now, the node returns a distinct
  retryable unavailability (`UNAVAILABLE` / HTTP `503`) so clients do not mistake load for bad
  credentials.

### Covered Listeners And Entry Points

Every client-facing and console-facing entry point authenticates through the same
`UserAuthentication` boundary:

| Transport | Entry points | Binding and cutoff |
| --- | --- | --- |
| Native gRPC (`SessionService`) | `Exchange`, `UploadResource`, `DownloadBackup`, `RestoreBackup` | Authenticates once from `authorization: Basic ...` metadata, binds `UserAccountId` and `CredentialRevision`, guards every admission/response with `while_current` and `revoked()`. |
| Web console HTTP | `GET /console/auth`, `POST /console/resources/upload` | Authenticates from `Authorization` header (or `?auth=` query parameter for browser upgrades); `GET /console/auth` verifies credentials without opening a session; upload checks `revoked()` and `while_current` across admission and reply. |
| Web console WebSockets | `/console/session`, `/console/backups/download`, `/console/backups/restore` | Authenticates once at upgrade, binds `UserAccountId`, observes `revoked()` alongside reads, writes, and backpressured outbound frames. |

No internal or cluster-interconnect peer authentication uses user passwords; node-to-node links
use mutual TLS as specified in [Cluster Interconnect](./interconnect.md).

## Session Cutoff And In-Flight Work

### Atomic Local Publication And Watchers

`CredentialSessions` (`crates/consensus/src/credential_sessions.rs`) stores at most one weak
reference (`StdWeak<CredentialSession>`) per `UserAccountId`. Idle accounts with no active calls
hold no entry or notification channel.

During sign-in, `CredentialSessions::bind` acquires the consensus state-machine read lock,
confirms the account still exists, is `Enabled`, and matches the verified `CredentialRevision`,
and registers the session before releasing the lock. A sign-in whose PBKDF2 check finished after
a concurrent password change, disable, or deletion fails to bind and is rejected.

Whenever consensus publishes a new `StateMachineData` — whether after applying log entries or
after installing a Raft snapshot — `CredentialSessions::publish` runs inside the same state
publication write lock. If the user map changed (`!state.users.shares_entries(&preceding.users)`),
it scans active accounts and sends `CredentialRevocation` over each superseded account's watch
channel whenever:

- the account was deleted;
- the account's `UserAccountId` changed (delete + recreate under the same name);
- the account's status is no longer `Enabled`; or
- the account's `CredentialRevision` no longer matches the session's bound revision (including a
  node that skipped an intervening disable-then-enable or password rotation via snapshot install).

Because sessions subscribe before observing state and wake directly on the watch channel, no node
polls the directory, hashes per command, or scans users per frame.

### Cutoff Semantics Across Operations

When `UserAuthentication::revoked()` fires:

- **Native and console sessions** stop admitting new commands, reads, subscriptions, domain clock
  attachments, producers, consumers, and completions; stop sending further protected outbound
  frames (bytes already handed to the OS transport cannot be recalled); emit one typed
  `SessionEnding::AuthenticationRevoked` notice without exposing why credentials changed; and close
  even when the client is slow or its outbound queue is full.
- **Self password change** carries the originating `CommandExecutionReference` inside
  `CredentialRevocation::command`. The session delivers that command's own terminal reply ahead of
  `SessionEnding::AuthenticationRevoked` when the channel permits, then closes with no further
  access.
- **Separate streams** (`UploadResource`, `DownloadBackup`, `RestoreBackup`, console HTTP/WS calls)
  end immediately with `UNAUTHENTICATED` / `AuthenticationRevoked` and release pre-admission
  reservations.
- **Effects in flight** are preserved truthfully: a committed command, an admitted upload or
  restore, or a committing transaction continues under its original authority. Open uncommitted
  transactions detach and expire normally. An operator who lost the reply to a self-change or
  another admitted command signs in with fresh credentials and recovers the outcome under the
  original `CommandExecutionReference` — only the same `UserAccountId` may recover it.
- **Re-enablement, repeating the same password, or reusing the login name** never revives an
  earlier session. Other accounts' sessions remain unaffected.
- **Disconnected servers** may continue honoring an earlier local view for local reads until they
  reconnect and catch up by Raft log or snapshot installation. An isolated minority cannot commit
  conflicting administrative changes.

## Redaction And Privacy Boundaries

User password protection spans parsing, tooling, wire boundaries, and server storage:

1. **Grammar-driven redaction (`crates/plexus/src/user/secret.rs`).** Recognizes password
   positions in `CREATE [IF NOT EXISTS] USER` and `ALTER USER ... SET PASSWORD`. Recoverable
   literals are replaced with the unrunnable placeholder `<redacted>` while mapping non-secret
   spans accurately for diagnostics and completion. Malformed, unfinished, escaped-quote,
   unquoted, or mistyped password inputs trigger whole-submission protection that suppresses
   source frames, blocks completion inside/across the secret, and omits the input from history.
2. **REPL and console history omission.** Any submission entering a user password position (valid
   or malformed, single-line or multiline) is omitted completely from `nervix-cli`'s
   `.nervix_client_history` and the web console's `CommandHistory`. Existing history files on disk
   are not rewritten.
3. **Web console UI hygiene.** Password inputs are masked; confirmation previews display
   `ALTER USER <name> SET PASSWORD '********';`; draft password fields clear on dialog dismissal,
   completion, sign-out, or authentication loss; `?auth=` WebSocket URLs are never logged; and
   browser session state never persists raw passwords.
4. **Zeroization and opaque `Debug`.** `UserPassword`, `CreateUser::password`,
   `SetUserPassword::password`, `BasicAuthCredentials::password`, `ExecutionHandle::query`,
   temporary Basic auth headers, and FFI `ConnectionOptions` zeroize password buffers on drop and
   omit secrets from `Debug` output.
5. **Server storage and observability.** `PersistentCommandRequest` stores redacted source while
   preserving exact retry conflict checks via password-free fingerprints. Administrative audit
   logs record authenticated actor, target, execution reference, and outcome without credentials
   or label contents. Metric families never carry user names.

## Backup, Restore And Archive Sensitivity

- **Scope separation.** A domain backup contains no cluster users. A cluster backup archives the
  committed user directory — canonical names, `PasswordCredential`s (salt, iteration count,
  64-byte digest), `UserAccessStatus`, and labels — under the backup's captured label policy.
  Cluster archives therefore contain offline-verifiable password hashes and must be protected with
  the same access controls as consensus storage.
- **Restore policies.** `RESTORE ... ON EXISTING USER FAIL | SKIP | REPLACE` runs through the pure
  safety evaluator `restore_user_entry_action` (`crates/models/src/user_access.rs`) during both
  dry-run and commit:
  - `FAIL` refuses the restore if any archived user name already exists in the target cluster.
  - `SKIP` keeps every existing target account untouched and creates only absent archived users.
  - `REPLACE` overwrites matching accounts with the archived credential, status, and labels, and
    creates absent archived users.
  - Under every policy, a restore is refused if it would disable the submitting operator or leave
    zero enabled accounts on the cluster.
  - Replacing an existing account's credential or status advances its `CredentialRevision` and
    triggers `CredentialSessions::publish`, ending active sessions for that account on every node
    as it applies the restore.
- **Intentional rollback.** Restoring an earlier cluster backup with `ON EXISTING USER REPLACE`
  reinstates archived credentials and access statuses for named accounts in the archive; it does
  not automatically delete accounts created after the backup unless the operator removes them
  explicitly.

## Password Storage And The FIPS 140-3 Claim

Both ordinary and FIPS builds execute PBKDF2-HMAC-SHA-512 exclusively through
`nervix_crypto::password` backed by AWS-LC:

- **Applicable standards:** [NIST SP 800-63B-4 §3.1.1.2](https://pages.nist.gov/800-63-4/sp800-63b.html#passwordver)
  specifies PBKDF2 for password verification; [NIST SP 800-132](https://csrc.nist.gov/pubs/sp/800/132/final)
  covers password-based key derivation for storage applications.
- **Module boundary:** [CMVP Certificate 5596](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596)
  validates the named AWS-LC module under its operating conditions; its security policy (§2.7)
  restricts PBKDF2 derived keys to storage applications.
- **Documented assumptions and inventory:** `tests/fips-module.toml` records the explicit
  `password-verifier` assumption and crate-build assumptions; `tests/fips-services.toml` registers
  both `password-login` (approved PBKDF2 bounds across creation, password replacement, replay,
  disabled accounts, and equal-work dummy verification) and `password-unsupported-profile`
  (refused before calling the module).
- **What is NOT claimed:** Passing ordinary and FIPS tests or verifying AWS-LC service indicators
  does **not** certify Nervix as a FIPS 140-3 validated product, does not settle external audit
  acceptance of PBKDF2 for application sign-in beyond the documented `password-verifier`
  assumption, and does **not** claim full NIST SP 800-63B conformance (for example, blocklisted
  password checks, NFC normalization, and keyed offline-cracking protection are separate future
  work).

## Contributor Checklists

Every change that touches commands, credentials, user-owned state, observers, or session
transports must preserve the invariants above:

### Adding A New Command

1. Enforce authentication through the session's `UserAuthentication`; never add an unauthenticated
   administrative path.
2. Anchor persistent command execution, transaction, upload, download, or restore ownership to
   `UserAccountId`, never to `UserName`.
3. Declare clearly whether the command is cluster-scoped (no `USE` required, outside domain
   transactions) or domain-scoped, and whether single-statement reads may run beside an attached
   transaction.
4. Keep sensitive arguments out of command history, diagnostics, autocomplete, logs, and metrics.

### Adding A Credential Writer Or Password-Bearing Syntax

1. Route every user password creation or replacement through `UserPassword`, `PasswordCost`,
   `USER_PASSWORD_PBKDF2_ITERATIONS`, `nervix_crypto::password`, and the password semaphore.
2. Extend `crates/plexus/src/user/secret.rs` so grammar-driven redaction, whole-submission
   malformed protection, REPL/console history omission, and Bolero redaction properties cover the
   new form.
3. Zeroize temporary credential buffers on drop, redact `Debug` implementations, and extend
   `tests/fips-services.toml` and `just test-password-scenarios` (ordinary and FIPS).
4. Keep external connector credentials (mounted secret files, tokens, keys) separate from cluster
   user accounts and never reuse cluster user passwords for connector authentication.

### Adding User-Bearing Consensus Or Archive State

1. Key long-lived ownership by `UserAccountId` so deleting and recreating a login name can never
   transfer prior ownership.
2. Preserve `UserDirectoryBootstrap` single-decision semantics and pure safety decisions
   (`decide_user_access_change`, `decide_user_deletion`, `restore_user_entry_action`) with their
   Kani proofs.
3. Never serialize raw passwords; validate `PasswordCost` and `EntityLabelPolicy` at every decode
   and restore boundary.

### Adding An Observer Or Session Transport

1. Authenticate once at connection or call admission via `src/application/authentication.rs` and
   share `AuthenticationPacing` and uniform verification behavior.
2. Bind `UserAuthentication`, guard every admission and protected outbound frame with
   `while_current`, and select on `revoked()` across idle waits and backpressured writes so a slow
   client cannot delay revocation.
3. Surface revocation using the transport's typed signal (`SessionEnding::AuthenticationRevoked`,
   gRPC `UNAUTHENTICATED`, or HTTP `401`) without disclosing whether the password changed or the
   account was suspended or deleted.
4. Preserve already-admitted work truthfully and release pre-admission reservations on cutoff.

## Guarantees And Limits

- **Guarantees:**
  - Every enabled account has identical cluster-wide administrative authority across all domains.
  - No single command or concurrent pair of commands can disable or delete the last enabled user
    or let a user disable or delete themselves.
  - Deleting an account removes its credential and labels atomically; reusing the name creates a
    fresh `UserAccountId` that can never access the former account's retained work.
  - Password changes, suspensions, deletions, and credential-replacing restores revoke affected
    local sessions atomically on Raft log apply and snapshot installation, including backpressured
    sessions.
  - Unauthenticated sign-in never reveals whether a user exists or is disabled.
  - Passwords never enter REPL history, web console history, diagnostics, `SHOW CREATE USER`,
    logs, or metrics.
- **Limits:**
  - No roles, RBAC/ReBAC, per-domain accounts, protected super-admin tier, SAML/OIDC SSO, or
    external identity mapping exist in this design.
  - Revocation follows ordinary Raft application; a partitioned server that cannot reach the
    majority keeps its earlier view until it catches up.
  - If an operator loses every remaining enabled account's password, Nervix provides no built-in
    password-reset backdoor; recovery requires restoring a backup with known credentials or
    rebuilding the cluster.
  - Existing immutable backup archives, retained command audit evidence, and logs keep their own
    retention lifetimes after a user is deleted.

## Qualification Evidence

Each form of evidence below covers what it names and nothing more:

| Evidence | What it establishes |
| --- | --- |
| Public Cucumber scenarios (`tests/features/cluster/{password_credentials,password_profile,password_privacy,password_rotation,authentication,user_directory,user_access,user_deletion}.feature`, `tests/features/runtime/client_traffic.feature`, `tests/features/web-console/users_panel.feature`) on 1 and 3 nodes, run via `just test-password-scenarios ordinary` and `just test-password-scenarios fips` | End-to-end user creation, password profile refusals, history/diagnostic redaction, directory inspection, password rotation, suspension/re-enablement, permanent deletion, bootstrap persistence across restart, isolated name reuse, lost-reply recovery, backup/restore under all three `ExistingUserPolicy` modes, and the real-browser Playwright Users panel on both AWS-LC builds. |
| `just validate-fips-module`, `just test-signature-vectors ordinary`, `just test-signature-vectors fips` | AWS-LC PBKDF2-HMAC-SHA-512 test vectors at the profile bounds, FIPS service-indicator approval at and refusal below module bounds, and `tests/fips-module.toml` / `tests/fips-services.toml` integrity. |
| Client conformance and host suites (`just validate-client-suites`, `just test-client-conformance`, `crates/client-wire/conformance/server_command_user_*.nxsm`, `server_session_authentication_revoked.nxsm`) | Typed `UserInspection`, `SessionEnding::AuthenticationRevoked`, and anchored host suite coverage across Rust, C/C++, Python (including `nervix_client.pyi`), Ruby, and JVM. |
| Registered Bolero properties (`plexus-user-password-redaction`, `plexus-user-password-malformed`, `password-credentials`, `password-credentials-malformed`, `authentication-quota-clock`, `client-wire-user-inspection`, `client-wire-user-inspection-malformed`, `console-users-panel-drafts`, plus canonical Plexus, Model, consensus, backup, and client-wire round-trip targets in `tests/bolero-targets.toml`) | Lossless round trips, malformed-input rejection, password-redaction invariants, and web console draft lowering across randomized and corpus inputs. |
| Registered Kani proofs (`credential-revision-continuation`, `user-account-id-monotonic-exhaustion`, `user-access-ordered-decision`, `user-deletion-ordered-decision`, `restore-users-safety-policy` in `crates/models/src/password_credential.rs` and `crates/models/src/user_access.rs`) | Exhaustive verification over exact credential-revision continuation, full-width `UserAccountId` monotonicity/exhaustion, actor/target/status/count combinations, and restore policy matrices with boundary witnesses and negative qualification. See [Kani Proofs](./kani-proofs.md). |
| Registered Shuttle checks (`credential_sessions::shuttle_tests::*`, `user_directory::tests::shuttle_*`, `entity_labels::tests::shuttle_two_user_label_edits_*`, `restore::shuttle_tests::*` in `crates/model-harness/shuttle-inventory.toml`) | Deterministic schedule exploration and nondeterminism checks over concurrent sign-in vs. mutation, concurrent mutual disables/deletes, skipped disable-then-enable snapshot revocation, and directory reads racing commits. |
| Deterministic Turmoil simulations (`tests/whole_nodes_turmoil.rs` — `whole_nodes_revoke_a_suspended_and_restored_session_after_a_partition_and_snapshot`, `whole_nodes_revoke_a_deleted_and_recreated_session_and_reject_deleted_bootstrap_after_snapshot`) | Multi-node network partitions, leader elections, snapshot catch-up revocation, and deleted-bootstrap rejection under recorded seeds. |
| Loom applicability | No custom atomic protocol is introduced by cluster user management; synchronization reuses `RwLock<StateMachineData>`, `Mutex<BTreeMap>`, and `watch::Sender`, so no user-specific Loom model is required. |
| Deloxide inventory (`tests/deloxide-inventory.toml` entries covering `@password_credentials`, `@password_rotation`, `@user_access`, `@user_deletion`) | Tracks lock ordering across password semaphore admission, consensus publication, restore, and session cutoff; async-only waits are covered by Shuttle and Turmoil instead. Under the repository's temporary CI cost policy, Deloxide and fuzz CI lanes are disabled while inventory checks stay active. |
| External Cluster Chaos (`scripts/chaos/{password-rotation,user-access,user-deletion}-scenario.sh`, see [External Cluster Chaos](./cluster-chaos.md)) | Packaged-image multi-node leader election, password rotation, account suspension/re-enablement, permanent deletion (including the initial bootstrap account), and active session cutoff under continuous traffic. |
