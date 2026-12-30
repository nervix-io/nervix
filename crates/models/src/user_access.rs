//! Cluster user access suspension, re-enablement, and restore safety rules.
//!
//! Layer: vocabulary.
//! - **Owns.** The `ALTER USER <name> DISABLE | ENABLE` statement model and the pure synchronous
//!   safety decisions for access-status changes and user-directory restores.
//! - **Depends on.** Validated user names, credential revisions, access status, and restore user
//!   policies.
//! - **Must not know.** Parsing, consensus storage, sessions, or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        vocabulary,
        reason = "owns user access statement models and pure access-safety decisions"
    )
)]

use std::collections::BTreeMap;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{CredentialRevision, ExistingUserPolicy, UserAccessStatus, UserName};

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

/// The single ordered synchronous outcome for `ALTER USER <name> DISABLE | ENABLE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserAccessDecision {
    /// Apply the requested status change.
    Apply(UserAccessStatus),
    /// The caller is authorized and the target already has the requested status.
    Unchanged,
    /// The submitting account is missing, disabled, or no longer at the authenticated revision.
    ActorSuperseded,
    /// The target account does not exist in the committed directory.
    TargetMissing,
    /// The submitting account attempted to disable itself.
    SelfTarget,
    /// Disabling the target would leave zero enabled accounts.
    LastEnabledUser,
}

/// Decides a single `ALTER USER <name> DISABLE | ENABLE` request in one ordered check:
///
/// 1. The actor is still present, enabled, and at `authenticated_at`.
/// 2. The target exists.
/// 3. Only a different authenticated account may disable a user.
/// 4. A permitted request for the target's current status succeeds as `Unchanged`.
/// 5. Disabling an enabled account must leave at least one enabled account.
pub fn decide_user_access_change(
    actor: Option<(UserAccessStatus, CredentialRevision)>,
    authenticated_at: CredentialRevision,
    target: Option<UserAccessStatus>,
    same_account: bool,
    desired: UserAccessStatus,
    enabled_count: usize,
) -> UserAccessDecision {
    let Some((actor_status, actor_revision)) = actor else {
        return UserAccessDecision::ActorSuperseded;
    };
    if !matches!(actor_status, UserAccessStatus::Enabled)
        || !actor_revision.matches(Some(authenticated_at))
    {
        return UserAccessDecision::ActorSuperseded;
    }
    let Some(current_status) = target else {
        return UserAccessDecision::TargetMissing;
    };
    if matches!(desired, UserAccessStatus::Disabled) && same_account {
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
/// - `REPLACE` rejects any replacement that would disable `initiating_user` (even if another user
///   remains enabled), while permitting an enabled self-replacement.
/// - Every policy requires at least one enabled account to remain after applying the candidate set.
pub fn decide_restore_users_safety<'a>(
    existing: &BTreeMap<UserName, UserAccessStatus>,
    archived: impl IntoIterator<Item = (&'a UserName, UserAccessStatus)>,
    policy: ExistingUserPolicy,
    initiating_user: Option<&UserName>,
) -> RestoreUsersSafety {
    let mut resulting: BTreeMap<&UserName, UserAccessStatus> = existing
        .iter()
        .map(|(name, status)| (name, *status))
        .collect();
    let mut self_disable: Option<UserName> = None;

    for (name, archived_status) in archived {
        let current = existing.get(name).copied();
        match restore_user_entry_action(current, archived_status, policy) {
            RestoreUserEntryAction::ConflictExisting => {
                return RestoreUsersSafety::UserExists(name.clone());
            }
            RestoreUserEntryAction::Create(status) => {
                resulting.insert(name, status);
            }
            RestoreUserEntryAction::Skip(_) => {}
            RestoreUserEntryAction::Replace { next, .. } => {
                if initiating_user.is_some_and(|actor| actor == name)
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
    use meticulous::ResultExt as _;

    use super::*;

    fn user(name: &str) -> UserName {
        UserName::parse(name).assured("the fixture names a valid user")
    }

    #[test]
    fn ordered_decision_enforces_actor_target_self_unchanged_and_last_enabled() {
        let rev = CredentialRevision::at_revision(5);
        let stale = CredentialRevision::at_revision(4);

        assert_eq!(
            decide_user_access_change(
                None,
                rev,
                Some(UserAccessStatus::Enabled),
                false,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Disabled, rev)),
                rev,
                Some(UserAccessStatus::Enabled),
                false,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                stale,
                Some(UserAccessStatus::Enabled),
                false,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::ActorSuperseded
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                None,
                false,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::TargetMissing
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Enabled),
                true,
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::SelfTarget
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Enabled),
                true,
                UserAccessStatus::Enabled,
                1,
            ),
            UserAccessDecision::Unchanged
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Disabled),
                false,
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::Unchanged
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Enabled),
                false,
                UserAccessStatus::Disabled,
                1,
            ),
            UserAccessDecision::LastEnabledUser
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Enabled),
                false,
                UserAccessStatus::Disabled,
                2,
            ),
            UserAccessDecision::Apply(UserAccessStatus::Disabled)
        );
        assert_eq!(
            decide_user_access_change(
                Some((UserAccessStatus::Enabled, rev)),
                rev,
                Some(UserAccessStatus::Disabled),
                false,
                UserAccessStatus::Enabled,
                1,
            ),
            UserAccessDecision::Apply(UserAccessStatus::Enabled)
        );
    }

    #[test]
    fn restore_safety_checks_self_disable_last_enabled_and_policies() {
        let alice = user("alice");
        let bob = user("bob");
        let carol = user("carol");
        let existing = BTreeMap::from([
            (alice.clone(), UserAccessStatus::Enabled),
            (bob.clone(), UserAccessStatus::Enabled),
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
                Some(&alice),
            ),
            RestoreUsersSafety::SelfDisable(alice.clone())
        );

        // SKIP leaves the initiating user untouched even if archived as disabled.
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                self_disable_archive,
                ExistingUserPolicy::Skip,
                Some(&alice),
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
                Some(&alice),
            ),
            RestoreUsersSafety::UserExists(bob.clone())
        );

        // Enabled self-replace is permitted.
        assert_eq!(
            decide_restore_users_safety(
                &existing,
                [(&alice, UserAccessStatus::Enabled)],
                ExistingUserPolicy::Replace,
                Some(&alice),
            ),
            RestoreUsersSafety::Allowed
        );

        // Concurrent disable of alice leaves only bob enabled; alice's restore disabling bob
        // would leave zero enabled accounts.
        let concurrent_existing = BTreeMap::from([
            (alice.clone(), UserAccessStatus::Disabled),
            (bob.clone(), UserAccessStatus::Enabled),
        ]);
        assert_eq!(
            decide_restore_users_safety(
                &concurrent_existing,
                [(&bob, UserAccessStatus::Disabled)],
                ExistingUserPolicy::Replace,
                Some(&alice),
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

    #[kani::proof]
    fn user_access_decision_enforces_ordered_guards_and_never_disables_self_or_last_enabled() {
        let actor = if kani::any() {
            Some((any_status(), CredentialRevision::at_revision(kani::any())))
        } else {
            None
        };
        let authenticated_at = CredentialRevision::at_revision(kani::any());
        let target = if kani::any() {
            Some(any_status())
        } else {
            None
        };
        let same_account: bool = kani::any();
        let desired = any_status();
        let enabled_count: usize = kani::any();

        let decision = decide_user_access_change(
            actor,
            authenticated_at,
            target,
            same_account,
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

        let actor_ok = matches!(
            actor,
            Some((UserAccessStatus::Enabled, rev)) if rev == authenticated_at
        );
        if !actor_ok {
            assert_eq!(decision, UserAccessDecision::ActorSuperseded);
            return;
        }
        let Some(current) = target else {
            assert_eq!(decision, UserAccessDecision::TargetMissing);
            return;
        };
        if desired == UserAccessStatus::Disabled && same_account {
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
