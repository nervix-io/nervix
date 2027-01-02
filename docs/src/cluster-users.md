# Cluster Users

*Plexus, the Nervix graph definition language.*

Nervix keeps one cluster-wide user directory across all domains. Every enabled account has full
administrative authority to run any Plexus command in any domain, including creating, modifying,
suspending, or deleting other accounts. Separate accounts give each person or program its own
password and revocation boundary without adding roles or isolating administrators from one
another.

[Cluster User Management](./cluster-user-management.md) explains the architecture behind the
directory, immutable account identities, session cutoff, redaction, and the exact boundaries of
the FIPS 140-3 claim.

## End-To-End Walkthrough: From First Login To Retiring `default`

A fresh cluster starts with one initial account named `default`, configured through
`--initial-user-password` or `NERVIX_INITIAL_USER_PASSWORD`. Follow the steps below to create
individual accounts, verify an alternate login, retire `default`, rotate a password, suspend and
restore a teammate, and delete an account cleanly.

All user management commands are **cluster-scoped**: they work without `USE <domain>` and must run
outside a domain transaction (`BEGIN` … `COMMIT`). Single-statement read commands can still run
beside an attached transaction without altering it.

### 1. Confirm Your Current Login And Directory

Connect over TLS with `nervix-cli` (or open the web console) using the initial `default`
credentials, then inspect the current login and committed directory:

```plexus
SHOW CURRENT USER;
SHOW USERS;
```

Example text output (`FORMAT TEXT`, the default):

```text
current_user: default
```

```text
revision: 4
users:
- default (enabled)
```

Add `FORMAT JSON` to any read statement for lossless JSON output:

```plexus
SHOW USERS LIMIT 20 FORMAT JSON;
```

### 2. Create Separate Accounts With Labels

Every password must satisfy the [password profile](./cryptography.md#the-password-profile): at
least 15 Unicode code points and at most 128 UTF-8 bytes. Prefer entering password-bearing
statements interactively over TLS rather than passing passwords in shell arguments or scripts.
`nervix-cli` and the web console omit password-bearing submissions from saved history and redact
password literals in diagnostics and previews.

```plexus
CREATE USER alice WITH PASSWORD 'alice-initial-passphrase-1'
  LABELS { 'team' = 'platform', 'role' = 'oncall' };
CREATE IF NOT EXISTS USER bob WITH PASSWORD 'bob-initial-passphrase-1'
  LABELS { 'team' = 'operations' };
```

- Login names are canonicalized to lower case and stay fixed while the account exists.
- `CREATE IF NOT EXISTS USER` succeeds as a no-op if the name already exists, leaving its
  password, access status, and labels untouched.

### 3. Inspect Accounts Without Exposing Passwords

Use `DESCRIBE USER` for complete labels and status, `SHOW CREATE USER` for a redacted creation
template, and `SHOW LABELS ON USER` / `SET LABELS ON USER` to view or edit labels:

```plexus
DESCRIBE USER alice;
SHOW CREATE USER alice;
SET LABELS ON USER alice { 'region' = 'us-east' };
SHOW LABELS ON USER alice;
```

Example text outputs:

```text
user: alice
status: enabled
revision: 7
labels:
  'role' = 'oncall'
  'team' = 'platform'
```

```text
CREATE USER alice WITH PASSWORD <redacted>
  LABELS {
    'role' = 'oncall',
    'team' = 'platform'
  };
status: enabled
revision: 7
```

`<redacted>` is unquoted and is not a valid password literal; replace it with a real quoted
password before executing a copied template. Password hashes, salts, PBKDF2 iteration counts, and
authentication history are never returned.

For large directories, page deterministically with `LIMIT` and `AFTER`:

```plexus
SHOW USERS LIMIT 2;
SHOW USERS LIMIT 2 AFTER bob;
```

When more entries follow (or a page is shrunk to fit session frame bounds), `SHOW USERS` returns a
`next_after` cursor naming the last user on the page.

### 4. Verify The Alternate Login And Retire `default`

No user can disable or delete themselves, and no command can leave zero enabled accounts. Before
retiring `default`, sign in as `alice` in a separate `nervix-cli` session (or browser tab) and
confirm it works:

```plexus
SHOW CURRENT USER;
```

Then delete `default` from `alice`'s session:

```plexus
DELETE USER default;
SHOW USERS;
```

- Every open session belonging to `default` receives `SessionEnding::AuthenticationRevoked` and
  closes as each server applies the deletion.
- Restarting nodes while `--initial-user-password` / `NERVIX_INITIAL_USER_PASSWORD` is still
  configured does **not** recreate `default`: the cluster's one-time bootstrap decision has
  already committed.

### 5. Rotate A Password And Observe Session Cutoff

Any enabled user can change their own password or reset another user's password:

```plexus
ALTER USER bob SET PASSWORD 'bob-rotated-passphrase-2';
ALTER USER alice SET PASSWORD 'alice-rotated-passphrase-2';
```

- Rotating `bob`'s password keeps `bob`'s account identity, access status, and labels, and ends
  all of `bob`'s open sessions across every transport as servers apply the change.
- Rotating your own password (`alice`) delivers the command's reply when the channel permits and
  then closes the session so you must sign in again with the new password.
- Repeating the same password still advances the credential revision and ends earlier sessions.
- **Recovering a lost reply:** If the network drops before you see the reply to a password change
  or deletion, `nervix-cli` exits with status `3` and prints the command's UUIDv7 execution
  reference (and the web console displays it on the sign-in screen). Sign in again as the same
  account and recover the recorded outcome using that original reference. A different account —
  even one later created under the same login name — cannot recover it.

### 6. Suspend And Re-Enable Versus Permanent Deletion

Use `DISABLE` and `ENABLE` for temporary suspension (for example during an incident or leave) and
`DELETE USER` for permanent removal:

```plexus
ALTER USER bob DISABLE;
DESCRIBE USER bob;
ALTER USER bob ENABLE;
DELETE USER bob;
```

| Action | Keeps password & labels | Keeps account identity & work ownership | Ends active sessions | Can target self | Can remove last enabled user |
| --- | --- | --- | --- | --- | --- |
| `ALTER USER <name> DISABLE` | Yes | Yes | Yes | No | No |
| `ALTER USER <name> ENABLE` | Yes | Yes | No (earlier sessions stay ended) | N/A | N/A |
| `DELETE USER <name>` | No (removed atomically) | No (name reuse gets a fresh identity) | Yes | No | No (disabled target allowed) |

- Repeating an account's current access state (`DISABLE` on a disabled user or `ENABLE` on an
  enabled user) succeeds as unchanged without ending sessions.
- Changing a disabled user's password or labels leaves the account disabled.
- An unauthenticated sign-in attempt for a disabled account returns the exact same generic
  refusal and takes the same verification work and pacing as a missing account.
- If a new `CREATE USER bob WITH PASSWORD '...';` runs after `DELETE USER bob;`, the new `bob`
  gets a fresh immutable account identity and cannot attach, observe, or recover the former
  `bob`'s transactions, retained command outcomes, backup downloads, restores, or uploads.

## Managing Users From CLI, Web Console, And Client Libraries

- **Command line client (`nervix-cli`):** Connect with `--username` and interactive password
  prompt (or `NERVIX_PASSWORD`) over TLS. Password-bearing statements never enter
  `.nervix_client_history`, diagnostics redact secrets, and uncertain outcomes exit with status
  `3` and the execution reference. See [Command Line Client](./client-tools-cli.md#uncertain-outcomes).
- **Web console:** Click **Users** in the top bar without selecting a domain to open the Users
  panel alongside the Plexus REPL. The panel runs the exact same Plexus statements for listing,
  paging, inspecting labels and redacted `SHOW CREATE USER` templates, creating users, editing
  labels, changing passwords (with masked inputs and `'********'` previews), disabling, enabling,
  and permanently deleting accounts. See
  [Web Console → Managing Cluster Users](./client-tools-web-console.md#managing-cluster-users).
- **Client libraries:** Every host binding exposes the typed `UserInspection` result directly
  from `CommandOutcome` (never parse display text) and surfaces revocation through its typed
  session-ending reason. See the [Client Implementation
  Manual](./client-implementation-manual.md#reading-cluster-users) and the anchored suite examples
  in each host guide:
  - [Rust Client Library](./client-library.md#inspect-cluster-users)
  - [Python Client Library](./client-library-python.md#inspect-cluster-users)
  - [Ruby Client Library](./client-library-ruby.md#inspect-cluster-users)
  - [JVM Client Library](./client-library-jvm.md#inspect-cluster-users)
  - [C And C++ Client Library](./client-library-c.md#inspect-cluster-users)

## Operational Risks, Recovery, And Boundaries

- **Full administrative access:** Every enabled account has equal authority over every domain and
  every other account. Treat every cluster login as an administrator credential.
- **Loss of all known passwords:** Nervix has no built-in unauthenticated password-reset path.
  Keep at least two independently held administrator accounts (or an offline recovery procedure
  backed by a cluster backup). If every enabled password is lost, you must restore a cluster
  backup whose credentials you hold or rebuild the cluster.
- **Disconnected servers:** User changes commit through normal Raft and revoke sessions on each
  node when that node applies the log entry or installs a snapshot. A server isolated from the
  majority keeps its earlier view for local reads until it catches up, though it cannot commit
  conflicting administrative changes on its own.
- **Backup archives and restore policies:** Domain backups exclude cluster users. Cluster backups
  include the committed user directory (with PBKDF2 salts and digests), so treat cluster archives
  as sensitive material. When restoring a cluster archive, choose one of the three policies:
  - `ON EXISTING USER FAIL` — refuse the restore if any archived login already exists on the target
    cluster;
  - `ON EXISTING USER SKIP` — keep existing target accounts untouched and add only missing accounts
    from the archive;
  - `ON EXISTING USER REPLACE` — overwrite matching target accounts with the archived credentials,
    access statuses, and labels, ending active sessions for replaced accounts as nodes apply the
    restore.

  Every policy refuses a restore that would disable the submitting operator or leave zero enabled
  accounts. Restoring an earlier cluster backup with `REPLACE` intentionally reverts matching
  accounts to their archived state; remove any unwanted newer accounts separately with
  `DELETE USER`. See [Backup And Restore](./backup-and-restore.md#what-a-restore-recreates).
- **FIPS 140-3 claim limits:** Password derivation and verification use AWS-LC
  PBKDF2-HMAC-SHA-512 inside the documented profile bounds, referencing NIST SP 800-63B-4 §3.1.1.2
  and CMVP Certificate 5596 (whose security policy §2.7 covers storage key derivation under
  SP 800-132). Passing ordinary and FIPS test suites does **not** certify Nervix as a FIPS
  140-3 validated product and does **not** claim full NIST SP 800-63B conformance. See
  [Cluster User Management → Password Storage And The FIPS 140-3
  Claim](./cluster-user-management.md#password-storage-and-the-fips-140-3-claim) and
  [Cryptography](./cryptography.md#service-coverage-for-sign-in).
