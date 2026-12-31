//! Cluster user account identity, lifecycle safety decisions, and restore rules.
//!
//! Layer: vocabulary.
//! - **Owns.** Immutable cluster account identities, one-time user directory bootstrap state,
//!   the `ALTER USER <name> DISABLE | ENABLE` and `DELETE USER <name>` statement models, and the
//!   pure synchronous safety decisions for password changes, access changes, deletions, and
//!   user-directory restores.
//! - **Depends on.** Validated user names, credential revisions, access status, and restore user
//!   policies.
//! - **Must not know.** Parsing, consensus storage, sessions, or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        vocabulary,
        reason = "owns user account identity, lifecycle statement models, and pure safety \
                  decisions"
    )
)]

use std::{collections::BTreeMap, fmt, num::NonZeroU64};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{CredentialRevision, ExistingUserPolicy, UserAccessStatus, UserName};

/// Immutable identity of one committed cluster user account.
///
/// Distinct from the fixed login name (`UserName`), which may be reused after deletion, and from
/// `CredentialRevision`, which advances whenever credentials or access state change.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct UserAccountId(NonZeroU64);

/// All representable `UserAccountId` values have been allocated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("cluster user account identity space is exhausted")]
pub struct UserAccountIdExhausted;

impl UserAccountId {
    /// The first account identity assigned by a fresh cluster directory.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Returns the strictly greater successor identity, or `UserAccountIdExhausted` at `u64::MAX`.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "pure monotonic account identity exhaustion check without I/O"
        )
    )]
    pub const fn next(self) -> Result<Self, UserAccountIdExhausted> {
        let Some(next) = self.0.get().checked_add(1) else {
            return Err(UserAccountIdExhausted);
        };
        let Some(nonzero) = NonZeroU64::new(next) else {
            return Err(UserAccountIdExhausted);
        };
        Ok(Self(nonzero))
    }
}

impl fmt::Display for UserAccountId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "account#{}", self.0)
    }
}

/// Whether the cluster's persistent user directory has completed its single initial provisioning
/// decision.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum UserDirectoryBootstrap {
    /// No initial provisioning decision has committed yet.
    #[default]
    Uninitialized,
    /// Initial provisioning has committed; startup settings may never recreate or reset accounts.
    Initialized,
}

/// Pure decision for whether an initial-user bootstrap proposal may create the initial account.
pub const fn decide_user_bootstrap(
    state: UserDirectoryBootstrap,
    existing_user_count: usize,
) -> bool {
    matches!(state, UserDirectoryBootstrap::Uninitialized) && existing_user_count == 0
}

/// Suspends or restores login access for one existing cluster account without altering its
/// password or labels.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SetUserAccess {
    pub name: UserName,
    pub status: UserAccessStatus,
}

impl SetUserAccess {
    pub fn to_canonical_plexus(&self) -> String {
        let action = match self.status {
            UserAccessStatus::Enabled => "ENABLE",
            UserAccessStatus::Disabled => "DISABLE",
        };
        format!("ALTER USER {} {action};", self.name.as_str())
    }
}

/// Permanently deletes one existing cluster user account, its credential, and its labels.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DeleteUser {
    pub name: UserName,
}

impl DeleteUser {
    pub fn to_canonical_plexus(&self) -> String {
        format!("DELETE USER {};", self.name.as_str())
    }
}

/// The single ordered synchronous outcome for `ALTER USER <name> SET PASSWORD ...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserPasswordChangeDecision {
    /// Apply the password change to the target account.
    Apply { is_self: bool },
    /// The submitting account is missing, disabled, or no longer at the authenticated revision.
    ActorSuperseded,
    /// The target account does not exist or no longer matches its bound identity.
    TargetMissing,
}

/// Decides a single `ALTER USER <name> SET PASSWORD ...` request in one ordered check.
pub fn decide_user_password_change(
    actor: Option<(UserAccountId, UserAccessStatus, CredentialRevision)>,
    authenticated_at: CredentialRevision,
    target: Option<UserAccountId>,
    expected_target: Option<UserAccountId>,
) -> UserPasswordChangeDecision {
    let Some((actor_id, actor_status, actor_revision)) = actor else {
        return UserPasswordChangeDecision::ActorSuperseded;
    };
    if !matches!(actor_status, UserAccessStatus::Enabled)
        || !actor_revision.matches(Some(authenticated_at))
    {
        return UserPasswordChangeDecision::ActorSuperseded;
    }
    let Some(target_id) = target else {
        return UserPasswordChangeDecision::TargetMissing;
    };
    if let Some(expected) = expected_target
        && expected != target_id
    {
        return UserPasswordChangeDecision::TargetMissing;
    }
    UserPasswordChangeDecision::Apply {
        is_self: actor_id == target_id,
    }
}

/// The single ordered synchronous outcome for `ALTER USER <name> DISABLE | ENABLE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserAccessDecision {
    /// Apply the requested status change.
    Apply(UserAccessStatus),
    /// The caller is authorized and the target already has the requested status.
    Unchanged,
    /// The submitting account is missing, disabled, or no longer at the authenticated revision.
    ActorSuperseded,
    /// The target account does not exist in the committed directory or changed identity.
    TargetMissing,
    /// The submitting account attempted to disable itself.
    SelfTarget,
    /// Disabling the target would leave zero enabled accounts.
    LastEnabledUser,
}

/// Decides a single `ALTER USER <name> DISABLE | ENABLE` request in one ordered check:
///
/// 1. The actor is still present, enabled, and at `authenticated_at`.
/// 2. The target exists and matches any bound `expected_target` identity.
/// 3. Only a different authenticated account may disable a user.
/// 4. A permitted request for the target's current status succeeds as `Unchanged`.
/// 5. Disabling an enabled account must leave at least one enabled account.
pub fn decide_user_access_change(
    actor: Option<(UserAccountId, UserAccessStatus, CredentialRevision)>,
    authenticated_at: CredentialRevision,
    target: Option<(UserAccountId, UserAccessStatus)>,
    expected_target: Option<UserAccountId>,
    desired: UserAccessStatus,
    enabled_count: usize,
) -> UserAccessDecision {
    let Some((actor_id, actor_status, actor_revision)) = actor else {
        return UserAccessDecision::ActorSuperseded;
    };
    if !matches!(actor_status, UserAccessStatus::Enabled)
        || !actor_revision.matches(Some(authenticated_at))
    {
        return UserAccessDecision::ActorSuperseded;
    }
    let Some((target_id, current_status)) = target else {
        return UserAccessDecision::TargetMissing;
    };
    if let Some(expected) = expected_target
        && expected != target_id
    {
        return UserAccessDecision::TargetMissing;
    }
    if matches!(desired, UserAccessStatus::Disabled) && actor_id == target_id {
        return UserAccessDecision::SelfTarget;
    }
    if matches!(
        (current_status, desired),
        (UserAccessStatus::Enabled, UserAccessStatus::Enabled)
            | (UserAccessStatus::Disabled, UserAccessStatus::Disabled)
    ) {
        return UserAccessDecision::Unchanged;
    }
    if matches!(desired, UserAccessStatus::Disabled) && enabled_count <= 1 {
        return UserAccessDecision::LastEnabledUser;
    }
    UserAccessDecision::Apply(desired)
}

/// The single ordered synchronous outcome for `DELETE USER <name>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserDeletionDecision {
    /// Permanently delete the target account.
    Delete,
    /// The submitting account is missing, disabled, or no longer at the authenticated revision.
    ActorSuperseded,
    /// The target account does not exist in the committed directory or changed identity.
    TargetMissing,
    /// The submitting account attempted to delete itself.
    SelfTarget,
    /// Deleting the target would leave zero enabled accounts.
    LastEnabledUser,
}

/// Decides a single `DELETE USER <name>` request in one ordered check:
///
/// 1. The actor is still present, enabled, and at `authenticated_at`.
/// 2. The target exists and matches any bound `expected_target` identity.
/// 3. Only a different authenticated account may delete a user.
/// 4. Deleting an enabled target must leave at least one enabled account (deleting a disabled
///    target does not decrease `enabled_count`).
pub fn decide_user_deletion(
    actor: Option<(UserAccountId, UserAccessStatus, CredentialRevision)>,
    authenticated_at: CredentialRevision,
    target: Option<(UserAccountId, UserAccessStatus)>,
    expected_target: Option<UserAccountId>,
    enabled_count: usize,
) -> UserDeletionDecision {
    let Some((actor_id, actor_status, actor_revision)) = actor else {
        return UserDeletionDecision::ActorSuperseded;
    };
    if !matches!(actor_status, UserAccessStatus::Enabled)
        || !actor_revision.matches(Some(authenticated_at))
    {
        return UserDeletionDecision::ActorSuperseded;
    }
    let Some((target_id, target_status)) = target else {
        return UserDeletionDecision::TargetMissing;
    };
    if let Some(expected) = expected_target
        && expected != target_id
    {
        return UserDeletionDecision::TargetMissing;
    }
    if actor_id == target_id {
        return UserDeletionDecision::SelfTarget;
    }
    if matches!(target_status, UserAccessStatus::Enabled) && enabled_count <= 1 {
        return UserDeletionDecision::LastEnabledUser;
    }
    UserDeletionDecision::Delete
}

/// What importing one archived user does against its existing status under a restore policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreUserEntryAction {
    Create(UserAccessStatus),
    Skip(UserAccessStatus),
    Replace {
        previous: UserAccessStatus,
        next: UserAccessStatus,
    },
    ConflictExisting,
}

/// Evaluates one archived user against the existing cluster entry under `policy`.
pub const fn restore_user_entry_action(
    existing: Option<UserAccessStatus>,
    archived: UserAccessStatus,
    policy: ExistingUserPolicy,
) -> RestoreUserEntryAction {
    match (existing, policy) {
        (None, _) => RestoreUserEntryAction::Create(archived),
        (Some(previous), ExistingUserPolicy::Skip) => RestoreUserEntryAction::Skip(previous),
        (Some(previous), ExistingUserPolicy::Replace) => RestoreUserEntryAction::Replace {
            previous,
            next: archived,
        },
        (Some(_), ExistingUserPolicy::Fail) => RestoreUserEntryAction::ConflictExisting,
    }
}

/// Safety verdict for importing a complete archived user set under a restore policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreUsersSafety {
    Allowed,
    UserExists(UserName),
    SelfDisable(UserName),
    LastEnabledUser,
}

/// Validates a complete archived user set against `existing` before any user is mutated.
///
/// - `FAIL` refuses if any archived user already exists.
/// - `SKIP` leaves existing users untouched and creates only absent archived users.
/// - `REPLACE` rejects any replacement that would disable `initiating_actor` (matched by immutable
///   `UserAccountId`, even if another user remains enabled), while permitting an enabled
///   self-replacement.
/// - Every policy requires at least one enabled account to remain after applying the candidate set.
pub fn decide_restore_users_safety<'a>(
    existing: &BTreeMap<UserName, (UserAccountId, UserAccessStatus)>,
    archived: impl IntoIterator<Item = (&'a UserName, UserAccessStatus)>,
    policy: ExistingUserPolicy,
    initiating_actor: Option<UserAccountId>,
) -> RestoreUsersSafety {
    let mut resulting: BTreeMap<&UserName, UserAccessStatus> = existing
        .iter()
        .map(|(name, (_, status))| (name, *status))
        .collect();
    let mut self_disable: Option<UserName> = None;

    for (name, archived_status) in archived {
        let current = existing.get(name).copied();
        match restore_user_entry_action(current.map(|(_, status)| status), archived_status, policy)
        {
            RestoreUserEntryAction::ConflictExisting => {
                return RestoreUsersSafety::UserExists(name.clone());
            }
            RestoreUserEntryAction::Create(status) => {
                resulting.insert(name, status);
            }
            RestoreUserEntryAction::Skip(_) => {}
            RestoreUserEntryAction::Replace { next, .. } => {
                if let Some((existing_id, _)) = current
                    && initiating_actor == Some(existing_id)
                    && next == UserAccessStatus::Disabled
                    && self_disable.is_none()
                {
                    self_disable = Some(name.clone());
                }
                resulting.insert(name, next);
            }
        }
    }

    if let Some(actor) = self_disable {
        return RestoreUsersSafety::SelfDisable(actor);
    }
    let enabled_after = resulting
        .values()
        .filter(|&&status| status == UserAccessStatus::Enabled)
        .count();
    if enabled_after == 0 {
        return RestoreUsersSafety::LastEnabledUser;
    }
    RestoreUsersSafety::Allowed
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    fn user(name: &str) -> UserName {
        UserName::parse(name).assured("the fixture names a valid user")
    }

    fn account(id: u64) -> UserAccountId {
        UserAccountId::new(NonZeroU64::new(id).verified("test account ids are non-zero"))
    }

    #[test]
    fn account_id_allocation_advances_and_detects_exhaustion() {
        let first = UserAccountId::FIRST;
        assert_eq!(first.get(), 1);
        let second = first.next().expect("second account id");
        assert_eq!(second.get(), 2);
        let max = UserAccountId::new(NonZeroU64::MAX);
        assert_eq!(max.next(), Err(UserAccountIdExhausted));
    }

    #[test]
    fn bootstrap_decision_allows_only_uninitialized_empty_directory() {
        assert!(decide_user_bootstrap(
            UserDirectoryBootstrap::Uninitialized,
            0
        ));
        assert!(!decide_user_bootstrap(
            UserDirectoryBootstrap::Uninitialized,
            1
        ));
        assert!(!decide_user_bootstrap(
            UserDirectoryBootstrap::Initialized,
            0
        ));
        assert!(!decide_user_bootstrap(
            UserDirectoryBootstrap::Initialized,
            2
        ));
    }

    #[test]
    fn ordered_decision_enforces_actor_target_self_unchanged_and_last_enabled() {
        let rev = CredentialRevision::at_revision(5);
        let stale = CredentialRevision::at_revision(4);
        let alice = account(1);
        let bob = account(2);
        let replaced_bob = account(3);

        assert_eq!(
            decide_user_access_change(
                None,
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Disabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                stale,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                None,
                None,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::TargetMissing
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((replaced_bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::TargetMissing
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((alice, UserAccessStatus::Enabled)),
                Some(alice),
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::SelfTarget
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((alice, UserAccessStatus::Enabled)),
                Some(alice),
                UserAccessStatus::Enabled,
                1,
            ),
            UserAccessDecision::Unchanged
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Disabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::Unchanged
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::LastEnabledUser
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::Apply(UserAccessStatus::Disabled)
        );
        assert_eq!(
            decide_user_access_change(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Disabled)),
                Some(bob),
                UserAccessStatus::Enabled,
                1,
            ),
            UserAccessDecision::Apply(UserAccessStatus::Enabled)
        );
    }

    #[test]
    fn deletion_decision_enforces_actor_target_identity_self_and_last_enabled() {
        let rev = CredentialRevision::at_revision(7);
        let alice = account(1);
        let bob = account(2);
        let new_bob = account(3);

        assert_eq!(
            decide_user_deletion(None, rev, Some((bob, UserAccessStatus::Enabled)), None, 2),
            UserDeletionDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_deletion(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((new_bob, UserAccessStatus::Enabled)),
                Some(bob),
                2,
            ),
            UserDeletionDecision::TargetMissing
        );
        assert_eq!(
            decide_user_deletion(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((alice, UserAccessStatus::Enabled)),
                Some(alice),
                2,
            ),
            UserDeletionDecision::SelfTarget
        );
        assert_eq!(
            decide_user_deletion(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                1,
            ),
            UserDeletionDecision::LastEnabledUser
        );
        assert_eq!(
            decide_user_deletion(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Disabled)),
                Some(bob),
                1,
            ),
            UserDeletionDecision::Delete
        );
        assert_eq!(
            decide_user_deletion(
                Some((alice, UserAccessStatus::Enabled, rev)),
                rev,
                Some((bob, UserAccessStatus::Enabled)),
                Some(bob),
                2,
            ),
            UserDeletionDecision::Delete
        );
    }

    #[test]
    fn restore_safety_checks_self_disable_last_enabled_and_policies() {
        let alice = user("alice");
        let bob = user("bob");
        let carol = user("carol");
        let alice_id = account(1);
        let bob_id = account(2);
        let existing = BTreeMap::from([
            (alice.clone(), (alice_id, UserAccessStatus::Enabled)),
            (bob.clone(), (bob_id, UserAccessStatus::Enabled)),
        ]);

        // Disabled self-replace is rejected even when another user stays enabled.
        let self_disable_archive = [
            (&alice, UserAccessStatus::Disabled),
            (&bob, UserAccessStatus::Enabled),
        ];
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                self_disable_archive,
                ExistingUserPolicy::Replace,
                Some(alice_id),
            ),
            RestoreUsersSafety::SelfDisable(alice.clone())
        );

        // SKIP leaves the initiating user untouched even if archived as disabled.
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                self_disable_archive,
                ExistingUserPolicy::Skip,
                Some(alice_id),
            ),
            RestoreUsersSafety::Allowed
        );

        // FAIL reports existing conflict.
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                [
                    (&carol, UserAccessStatus::Disabled),
                    (&bob, UserAccessStatus::Disabled)
                ],
                ExistingUserPolicy::Fail,
                Some(alice_id),
            ),
            RestoreUsersSafety::UserExists(bob.clone())
        );

        // Enabled self-replace is permitted.
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                [(&alice, UserAccessStatus::Enabled)],
                ExistingUserPolicy::Replace,
                Some(alice_id),
            ),
            RestoreUsersSafety::Allowed
        );

        // Concurrent disable of alice leaves only bob enabled; alice's restore disabling bob
        // would leave zero enabled accounts.
        let concurrent_existing = BTreeMap::from([
            (alice.clone(), (alice_id, UserAccessStatus::Disabled)),
            (bob.clone(), (bob_id, UserAccessStatus::Enabled)),
        ]);
        assert_eq!(
            decide_restore_users_safety(
                &concurrent_existing,
                [(&bob, UserAccessStatus::Disabled)],
                ExistingUserPolicy::Replace,
                Some(alice_id),
            ),
            RestoreUsersSafety::LastEnabledUser
        );
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn any_status() -> UserAccessStatus {
        if kani::any() {
            UserAccessStatus::Enabled
        } else {
            UserAccessStatus::Disabled
        }
    }

    fn any_policy() -> ExistingUserPolicy {
        match kani::any::<u8>() % 3 {
            0 => ExistingUserPolicy::Fail,
            1 => ExistingUserPolicy::Skip,
            _ => ExistingUserPolicy::Replace,
        }
    }

    fn any_account_id() -> UserAccountId {
        let raw: u64 = kani::any();
        kani::assume(raw != 0);
        UserAccountId::new(NonZeroU64::new(raw).unwrap())
    }

    #[kani::proof]
    fn user_account_id_allocation_is_strictly_monotonic_and_reports_exhaustion() {
        let current = any_account_id();
        match current.next() {
            Ok(next) => {
                assert!(current.get() < u64::MAX);
                assert_eq!(next.get(), current.get() + 1);
                assert!(next > current);
                assert!(next != current);
                kani::cover!(current == UserAccountId::FIRST);
            }
            Err(UserAccountIdExhausted) => {
                assert_eq!(current.get(), u64::MAX);
                kani::cover!(true);
            }
        }
    }

    #[kani::proof]
    fn user_access_decision_enforces_ordered_guards_and_never_disables_self_or_last_enabled() {
        let actor = if kani::any() {
            Some((
                any_account_id(),
                any_status(),
                CredentialRevision::at_revision(kani::any()),
            ))
        } else {
            None
        };
        let authenticated_at = CredentialRevision::at_revision(kani::any());
        let target = if kani::any() {
            Some((any_account_id(), any_status()))
        } else {
            None
        };
        let expected_target = if kani::any() {
            Some(any_account_id())
        } else {
            None
        };
        let desired = any_status();
        let enabled_count: usize = kani::any();

        let decision = decide_user_access_change(
            actor,
            authenticated_at,
            target,
            expected_target,
            desired,
            enabled_count,
        );

        kani::cover!(decision == UserAccessDecision::ActorSuperseded);
        kani::cover!(decision == UserAccessDecision::TargetMissing);
        kani::cover!(decision == UserAccessDecision::SelfTarget);
        kani::cover!(decision == UserAccessDecision::Unchanged);
        kani::cover!(decision == UserAccessDecision::LastEnabledUser);
        kani::cover!(decision == UserAccessDecision::Apply(UserAccessStatus::Disabled));
        kani::cover!(decision == UserAccessDecision::Apply(UserAccessStatus::Enabled));

        let Some((actor_id, UserAccessStatus::Enabled, rev)) = actor else {
            assert_eq!(decision, UserAccessDecision::ActorSuperseded);
            return;
        };
        if rev != authenticated_at {
            assert_eq!(decision, UserAccessDecision::ActorSuperseded);
            return;
        }
        let Some((target_id, current)) = target else {
            assert_eq!(decision, UserAccessDecision::TargetMissing);
            return;
        };
        if let Some(expected) = expected_target
            && expected != target_id
        {
            assert_eq!(decision, UserAccessDecision::TargetMissing);
            return;
        }
        if desired == UserAccessStatus::Disabled && actor_id == target_id {
            assert_eq!(decision, UserAccessDecision::SelfTarget);
            return;
        }
        if current == desired {
            assert_eq!(decision, UserAccessDecision::Unchanged);
            return;
        }
        if desired == UserAccessStatus::Disabled {
            if enabled_count <= 1 {
                assert_eq!(decision, UserAccessDecision::LastEnabledUser);
            } else {
                assert_eq!(
                    decision,
                    UserAccessDecision::Apply(UserAccessStatus::Disabled)
                );
                assert!(enabled_count - 1 >= 1);
            }
        } else {
            assert_eq!(
                decision,
                UserAccessDecision::Apply(UserAccessStatus::Enabled)
            );
        }
    }

    #[kani::proof]
    fn user_deletion_decision_enforces_identity_target_binding_and_last_enabled_guard() {
        let actor = if kani::any() {
            Some((
                any_account_id(),
                any_status(),
                CredentialRevision::at_revision(kani::any()),
            ))
        } else {
            None
        };
        let authenticated_at = CredentialRevision::at_revision(kani::any());
        let target = if kani::any() {
            Some((any_account_id(), any_status()))
        } else {
            None
        };
        let expected_target = if kani::any() {
            Some(any_account_id())
        } else {
            None
        };
        let enabled_count: usize = kani::any();

        let decision = decide_user_deletion(
            actor,
            authenticated_at,
            target,
            expected_target,
            enabled_count,
        );

        kani::cover!(decision == UserDeletionDecision::ActorSuperseded);
        kani::cover!(decision == UserDeletionDecision::TargetMissing);
        kani::cover!(decision == UserDeletionDecision::SelfTarget);
        kani::cover!(decision == UserDeletionDecision::LastEnabledUser);
        kani::cover!(decision == UserDeletionDecision::Delete);

        let Some((actor_id, UserAccessStatus::Enabled, rev)) = actor else {
            assert_eq!(decision, UserDeletionDecision::ActorSuperseded);
            return;
        };
        if rev != authenticated_at {
            assert_eq!(decision, UserDeletionDecision::ActorSuperseded);
            return;
        }
        let Some((target_id, target_status)) = target else {
            assert_eq!(decision, UserDeletionDecision::TargetMissing);
            return;
        };
        if let Some(expected) = expected_target
            && expected != target_id
        {
            assert_eq!(decision, UserDeletionDecision::TargetMissing);
            return;
        }
        if actor_id == target_id {
            assert_eq!(decision, UserDeletionDecision::SelfTarget);
            return;
        }
        if target_status == UserAccessStatus::Enabled {
            if enabled_count <= 1 {
                assert_eq!(decision, UserDeletionDecision::LastEnabledUser);
            } else {
                assert_eq!(decision, UserDeletionDecision::Delete);
                assert!(enabled_count - 1 >= 1);
            }
        } else {
            assert_eq!(decision, UserDeletionDecision::Delete);
        }
    }

    #[kani::proof]
    fn restore_users_entry_policy_never_allows_self_disable_or_zero_enabled_accounts() {
        const SLOTS: usize = 3;
        let mut existing: [Option<UserAccessStatus>; SLOTS] = [None; SLOTS];
        let mut archived: [Option<UserAccessStatus>; SLOTS] = [None; SLOTS];
        for slot in 0..SLOTS {
            if kani::any() {
                existing[slot] = Some(any_status());
            }
            if kani::any() {
                archived[slot] = Some(any_status());
            }
        }
        let policy = any_policy();
        let initiator: usize = kani::any();
        kani::assume(initiator < SLOTS);

        let mut resulting = existing;
        let mut conflict_existing = false;
        let mut self_disable = false;

        for slot in 0..SLOTS {
            if let Some(archived_status) = archived[slot] {
                match restore_user_entry_action(existing[slot], archived_status, policy) {
                    RestoreUserEntryAction::ConflictExisting => {
                        conflict_existing = true;
                        break;
                    }
                    RestoreUserEntryAction::Create(status) => {
                        resulting[slot] = Some(status);
                    }
                    RestoreUserEntryAction::Skip(previous) => {
                        assert_eq!(resulting[slot], Some(previous));
                    }
                    RestoreUserEntryAction::Replace { next, .. } => {
                        if slot == initiator && next == UserAccessStatus::Disabled {
                            self_disable = true;
                        }
                        resulting[slot] = Some(next);
                    }
                }
            }
        }

        let mut enabled_after = 0usize;
        for status in resulting {
            if status == Some(UserAccessStatus::Enabled) {
                enabled_after += 1;
            }
        }

        let allowed = !conflict_existing && !self_disable && enabled_after > 0;
        if allowed {
            assert!(enabled_after >= 1);
            if policy == ExistingUserPolicy::Replace
                && existing[initiator].is_some()
                && archived[initiator].is_some()
            {
                assert_eq!(resulting[initiator], Some(UserAccessStatus::Enabled));
            }
            if policy == ExistingUserPolicy::Skip {
                for slot in 0..SLOTS {
                    if existing[slot].is_some() {
                        assert_eq!(resulting[slot], existing[slot]);
                    }
                }
            }
        }

        kani::cover!(conflict_existing);
        kani::cover!(!conflict_existing && self_disable && enabled_after >= 1);
        kani::cover!(!conflict_existing && !self_disable && enabled_after == 0);
        kani::cover!(
            allowed
                && policy == ExistingUserPolicy::Replace
                && existing[initiator] == Some(UserAccessStatus::Enabled)
                && archived[initiator] == Some(UserAccessStatus::Enabled)
        );
    }
}
