//! Publishes local authentication invalidation with the applied user directory.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Binding a verified credential to the current applied revision and waking its holders
//!   when the revision that installed it is superseded.
//! - **Depends on.** The storage publication lock, applied user records and local notifications.
//! - **Must not know.** Password verification, clients, session protocols or what a call does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "local authentication follows the applied consensus directory"
    )
)]

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{CommandExecutionReference, CredentialRevision, UserAccountId, UserName};
use nervix_primitives::sync::{
    StdArc, StdWeak,
    blocking::{Mutex, RwLock},
    watch,
};

use crate::{StateMachineData, storage::StoreInner};

/// The only retained response a revoked credential can still receive is its own change.
#[derive(Debug, Clone)]
pub struct CredentialRevocation {
    pub command: Option<CommandExecutionReference>,
}

struct CredentialSession {
    account_id: UserAccountId,
    name: UserName,
    revision: CredentialRevision,
    ended: watch::Sender<Option<CredentialRevocation>>,
}

/// A local reference to the applied credential that authenticated a call.
#[derive(Clone)]
pub struct UserAuthentication(StdArc<CredentialSession>);

impl std::fmt::Debug for UserAuthentication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("UserAuthentication")
            .field("account_id", &self.account_id())
            .field("user", self.user())
            .field("revision", &self.revision())
            .finish_non_exhaustive()
    }
}

impl UserAuthentication {
    pub fn account_id(&self) -> UserAccountId {
        self.0.account_id
    }

    pub fn user(&self) -> &UserName {
        &self.0.name
    }

    pub fn revision(&self) -> CredentialRevision {
        self.0.revision
    }

    pub fn revocation(&self) -> Option<CredentialRevocation> {
        self.0.ended.borrow().clone()
    }

    /// Runs a synchronous admission decision before revocation, or declines to admit it.
    pub fn while_current<T>(&self, admit: impl FnOnce() -> T) -> Option<T> {
        let revoked = self.0.ended.borrow();
        if revoked.is_some() {
            return None;
        }
        let admitted = admit();
        drop(revoked);
        Some(admitted)
    }

    pub async fn revoked(&self) -> CredentialRevocation {
        let mut ended = self.0.ended.subscribe();
        let revoked = ended
            .wait_for(Option::is_some)
            .await
            .assured("this authentication holds the sender for its revocation");
        revoked
            .clone()
            .verified("the watch predicate only returns for a recorded revocation")
    }
}

/// At most one local notification per account in the applied directory. The map holds a weak
/// reference so an account with no active calls keeps neither the notification nor its buffer.
#[derive(Default)]
pub(super) struct CredentialSessions {
    users: Mutex<BTreeMap<UserAccountId, StdWeak<CredentialSession>>>,
}

impl StoreInner {
    pub(super) fn authenticate_current_credential(
        &self,
        account_id: UserAccountId,
        name: UserName,
        revision: CredentialRevision,
    ) -> Option<UserAuthentication> {
        self.credential_sessions
            .bind(&self.state_machine, account_id, name, revision)
    }
}

impl CredentialSessions {
    fn bind(
        &self,
        applied: &RwLock<StateMachineData>,
        account_id: UserAccountId,
        name: UserName,
        revision: CredentialRevision,
    ) -> Option<UserAuthentication> {
        let state = applied.read();
        let user = state.users.get(&name)?;
        if user.account_id != account_id
            || user.record.status != nervix_models::UserAccessStatus::Enabled
            || !user.credential_revision.matches(Some(revision))
        {
            return None;
        }
        // Register while retaining the same applied-state read used to verify the identity and
        // revision. The publication writer updates this map before releasing its write lock.
        let mut users = self.users.lock();
        let slot = users.entry(account_id).or_default();
        if let Some(session) = slot.upgrade()
            && session.revision.matches(Some(revision))
        {
            return Some(UserAuthentication(session));
        }
        let session = StdArc::new(CredentialSession {
            account_id,
            name,
            revision,
            ended: watch::channel(None).0,
        });
        *slot = StdArc::downgrade(&session);
        Some(UserAuthentication(session))
    }
    /// Runs within the state publication write lock, for a log range or an installed snapshot.
    pub(super) fn publish(&self, state: &StateMachineData, preceding: &StateMachineData) {
        if state.users.shares_entries(&preceding.users) {
            return;
        }
        let mut users = self.users.lock();
        let mut revoked = Vec::new();
        for (&account_id, slot) in users.iter() {
            let Some(session) = slot.upgrade() else {
                revoked.push((account_id, None));
                continue;
            };
            let user = state.users.get(&session.name);
            if user.is_some_and(|user| {
                user.account_id == account_id
                    && user.record.status == nervix_models::UserAccessStatus::Enabled
                    && user.credential_revision.matches(Some(session.revision))
            }) {
                continue;
            }
            let command = match user {
                Some(user) if user.account_id == account_id => {
                    match user.credential_change.as_ref() {
                        Some(change) if change.replaced.matches(Some(session.revision)) => {
                            Some(change.reference.clone())
                        }
                        _ => None,
                    }
                }
                _ => None,
            };
            revoked.push((account_id, Some((session, command))));
        }
        for (account_id, ending) in revoked {
            users.remove(&account_id);
            if let Some((session, command)) = ending {
                session
                    .ended
                    .send_replace(Some(CredentialRevocation { command }));
            }
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::{collections::BTreeSet, time::Duration};

    use nervix_models::{ClusterNodeName, EntityLabels, PasswordCredential, Timestamp};
    use nervix_primitives::{
        runtime::Builder,
        sync::{Arc, CancellationToken},
        thread,
    };
    use openraft::vote::RaftLeaderId as _;

    use super::*;
    use crate::{
        CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionEffect,
        ConsensusCommand, ConsensusResponse, LogIdOf, TypeConfig, UserRecord,
        apply_consensus_command,
    };

    fn log_id(revision: CredentialRevision) -> LogIdOf {
        LogIdOf::new(
            openraft::type_config::alias::CommittedLeaderIdOf::<TypeConfig>::new(
                1,
                ClusterNodeName::parse("node").assured("the model uses a valid leader name"),
            ),
            revision.revision(),
        )
    }

    fn password_change(
        actor: UserAccountId,
        name: &UserName,
        expected_target: Option<UserAccountId>,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let credential = PasswordCredential::from_parts(1000, [seed; 16], [seed; 64])
            .assured("the model uses valid credential records");
        let execution = CommandExecution::applying(
            reference,
            actor,
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::SetUserPassword {
                name: name.clone(),
                expected_target,
                password_credential: credential,
                authenticated_at,
            },
        );
        ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 8),
        }
    }

    fn publish_entry(
        applied: &RwLock<StateMachineData>,
        sessions: &CredentialSessions,
        revision: CredentialRevision,
        command: &ConsensusCommand,
    ) {
        let mut state = applied.write();
        let preceding = state.clone();
        state.last_applied_log_id = Some(log_id(revision));
        let result = apply_consensus_command(&mut state, command);
        assert_eq!(result.response, ConsensusResponse::Applied);
        sessions.publish(&state, &preceding);
    }

    #[test]
    fn shuttle_sign_in_racing_a_credential_publication_cannot_keep_the_superseded_credential() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            let name = UserName::parse("operator").assured("the fixture names a valid account");
            let original = CredentialRevision::at_revision(12);
            let replacement = CredentialRevision::at_revision(20);
            let current = CredentialRevision::at_revision(21);
            let first = CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
                .assured("the first command has a valid execution reference");
            let second = CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000002")
                .assured("the next command has a valid execution reference");
            let password = PasswordCredential::from_parts(1000, [1; 16], [1; 64])
                .assured("the fixture uses a valid credential shape");
            let mut state = StateMachineData {
                last_applied_log_id: Some(log_id(original)),
                ..StateMachineData::default()
            };
            let account_id = state
                .install_new_user(UserRecord {
                    name: name.clone(),
                    password_credential: password,
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("installing the initial account succeeds");
            let applied = Arc::new(RwLock::new(state));
            let sessions = Arc::new(CredentialSessions::default());
            let established = sessions
                .bind(&applied, account_id, name.clone(), original)
                .assured("the first sign-in sees the installed credential");
            let waiting = thread::spawn({
                let established = established.clone();
                move || {
                    Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .assured("the modeled runtime needs no external resources")
                        .block_on(established.revoked())
                }
            });
            let cancellation = CancellationToken::new();
            let leaving = thread::spawn({
                let established = established.clone();
                let cancellation = cancellation.clone();
                move || {
                    Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .assured("the modeled runtime needs no external resources")
                        .block_on(cancellation.run_until_cancelled(established.revoked()))
                }
            });
            let writer = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                let change = password_change(
                    account_id,
                    &name,
                    Some(account_id),
                    first.clone(),
                    original,
                    2,
                );
                let later =
                    password_change(account_id, &name, Some(account_id), second, replacement, 3);
                move || {
                    publish_entry(&applied, &sessions, replacement, &change);
                    publish_entry(&applied, &sessions, current, &later);
                    publish_entry(
                        &applied,
                        &sessions,
                        CredentialRevision::at_revision(22),
                        &change,
                    );
                }
            });
            let signing_in = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                let name = name.clone();
                move || sessions.bind(&applied, account_id, name, original)
            });
            cancellation.cancel();
            writer
                .join()
                .assured("the applied credential publication finishes");
            let revoked = waiting
                .join()
                .assured("publishing the new credential wakes the idle call");
            assert_eq!(revoked.command.as_ref(), Some(&first));
            if let Some(revoked) = leaving.join().assured("the departing call also ends") {
                assert_eq!(revoked.command.as_ref(), Some(&first));
            }
            let competing_call = signing_in.join().assured("the racing sign-in finishes");
            if let Some(competing_call) = competing_call {
                assert!(competing_call.revocation().is_some());
                assert!(competing_call.while_current(|| ()).is_none());
            }
            assert!(established.while_current(|| ()).is_none());
            assert!(
                sessions
                    .bind(&applied, account_id, name.clone(), original)
                    .is_none()
            );
            assert!(
                sessions
                    .bind(&applied, account_id, name, current)
                    .and_then(|new| new.while_current(|| ()))
                    .is_some()
            );
        });
    }

    fn access_change(
        actor: UserAccountId,
        target: &UserName,
        expected_target: Option<UserAccountId>,
        status: nervix_models::UserAccessStatus,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let execution = CommandExecution::applying(
            reference,
            actor,
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::SetUserAccess {
                name: target.clone(),
                expected_target,
                status,
                authenticated_at,
            },
        );
        ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 8),
        }
    }

    fn delete_user_command(
        actor: UserAccountId,
        target: &UserName,
        expected_target: Option<UserAccountId>,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let execution = CommandExecution::applying(
            reference,
            actor,
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::DeleteUser {
                name: target.clone(),
                expected_target,
                authenticated_at,
            },
        );
        ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 8),
        }
    }

    fn create_user_command(
        actor: UserAccountId,
        target: &UserName,
        password: PasswordCredential,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let execution = CommandExecution::applying(
            reference,
            actor,
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::CreateUser {
                if_not_exists: false,
                name: target.clone(),
                password_credential: password,
                labels: EntityLabels::default(),
                authenticated_at,
            },
        );
        ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy: CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 8),
        }
    }

    #[test]
    fn shuttle_concurrent_administrators_disabling_each_other_always_leave_one_enabled() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            let alice = UserName::parse("alice").assured("valid user name");
            let bob = UserName::parse("bob").assured("valid user name");
            let initial = CredentialRevision::at_revision(10);
            let password =
                PasswordCredential::from_parts(1000, [1; 16], [1; 64]).assured("valid credential");
            let mut state = StateMachineData {
                last_applied_log_id: Some(log_id(initial)),
                ..StateMachineData::default()
            };
            let alice_id = state
                .install_new_user(UserRecord {
                    name: alice.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("alice installs");
            let bob_id = state
                .install_new_user(UserRecord {
                    name: bob.clone(),
                    password_credential: password,
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("bob installs");
            let applied = Arc::new(RwLock::new(state));
            let sessions = Arc::new(CredentialSessions::default());
            let next_rev = Arc::new(Mutex::new(11_u64));
            let alice_session = sessions
                .bind(&applied, alice_id, alice.clone(), initial)
                .assured("alice signed in");
            let bob_session = sessions
                .bind(&applied, bob_id, bob.clone(), initial)
                .assured("bob signed in");

            let run_disable = |actor: UserAccountId,
                               target: UserName,
                               target_id: UserAccountId,
                               ref_hex: &str,
                               seed: u8| {
                let applied = applied.clone();
                let sessions = sessions.clone();
                let next_rev = next_rev.clone();
                let reference =
                    CommandExecutionReference::parse(ref_hex).assured("valid execution reference");
                let cmd = access_change(
                    actor,
                    &target,
                    Some(target_id),
                    nervix_models::UserAccessStatus::Disabled,
                    reference,
                    initial,
                    seed,
                );
                thread::spawn(move || {
                    let mut state = applied.write();
                    let preceding = state.clone();
                    let mut rev_guard = next_rev.lock();
                    let rev = *rev_guard;
                    *rev_guard += 1;
                    drop(rev_guard);
                    state.last_applied_log_id = Some(log_id(CredentialRevision::at_revision(rev)));
                    let result = apply_consensus_command(&mut state, &cmd);
                    sessions.publish(&state, &preceding);
                    result.response
                })
            };

            let t_alice = run_disable(
                alice_id,
                bob.clone(),
                bob_id,
                "018bcfe5-6800-7000-8000-000000000101",
                1,
            );
            let t_bob = run_disable(
                bob_id,
                alice.clone(),
                alice_id,
                "018bcfe5-6800-7000-8000-000000000102",
                2,
            );
            let r_alice = t_alice.join().assured("alice proposal finished");
            let r_bob = t_bob.join().assured("bob proposal finished");

            let final_state = applied.read();
            let alice_status = final_state
                .users
                .get(&alice)
                .assured("alice exists")
                .record
                .status;
            let bob_status = final_state
                .users
                .get(&bob)
                .assured("bob exists")
                .record
                .status;
            let enabled_count = [alice_status, bob_status]
                .into_iter()
                .filter(|&status| status == nervix_models::UserAccessStatus::Enabled)
                .count();
            assert_eq!(
                enabled_count, 1,
                "exactly one administrator remains enabled"
            );
            if r_alice == ConsensusResponse::Applied {
                assert!(matches!(
                    r_bob,
                    ConsensusResponse::Conflict(
                        crate::ConsensusConflict::UserAccessAuthenticationSuperseded
                    )
                ));
                assert_eq!(alice_status, nervix_models::UserAccessStatus::Enabled);
                assert_eq!(bob_status, nervix_models::UserAccessStatus::Disabled);
                assert!(alice_session.while_current(|| ()).is_some());
                assert!(bob_session.while_current(|| ()).is_none());
            } else {
                assert_eq!(r_bob, ConsensusResponse::Applied);
                assert!(matches!(
                    r_alice,
                    ConsensusResponse::Conflict(
                        crate::ConsensusConflict::UserAccessAuthenticationSuperseded
                    )
                ));
                assert_eq!(bob_status, nervix_models::UserAccessStatus::Enabled);
                assert_eq!(alice_status, nervix_models::UserAccessStatus::Disabled);
                assert!(bob_session.while_current(|| ()).is_some());
                assert!(alice_session.while_current(|| ()).is_none());
            }
        });
    }

    #[test]
    fn shuttle_concurrent_delete_and_disable_always_leave_one_enabled_user() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            let alice = UserName::parse("alice").assured("valid user name");
            let bob = UserName::parse("bob").assured("valid user name");
            let initial = CredentialRevision::at_revision(10);
            let password =
                PasswordCredential::from_parts(1000, [1; 16], [1; 64]).assured("valid credential");
            let mut state = StateMachineData {
                last_applied_log_id: Some(log_id(initial)),
                ..StateMachineData::default()
            };
            let alice_id = state
                .install_new_user(UserRecord {
                    name: alice.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("alice installs");
            let bob_id = state
                .install_new_user(UserRecord {
                    name: bob.clone(),
                    password_credential: password,
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("bob installs");
            let applied = Arc::new(RwLock::new(state));
            let sessions = Arc::new(CredentialSessions::default());
            let next_rev = Arc::new(Mutex::new(11_u64));
            let alice_session = sessions
                .bind(&applied, alice_id, alice.clone(), initial)
                .assured("alice signed in");
            let bob_session = sessions
                .bind(&applied, bob_id, bob.clone(), initial)
                .assured("bob signed in");

            let run_cmd = |cmd: ConsensusCommand| {
                let applied = applied.clone();
                let sessions = sessions.clone();
                let next_rev = next_rev.clone();
                thread::spawn(move || {
                    let mut state = applied.write();
                    let preceding = state.clone();
                    let mut rev_guard = next_rev.lock();
                    let rev = *rev_guard;
                    *rev_guard += 1;
                    drop(rev_guard);
                    state.last_applied_log_id = Some(log_id(CredentialRevision::at_revision(rev)));
                    let result = apply_consensus_command(&mut state, &cmd);
                    sessions.publish(&state, &preceding);
                    result.response
                })
            };

            let delete_bob = delete_user_command(
                alice_id,
                &bob,
                Some(bob_id),
                CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000301")
                    .assured("valid ref"),
                initial,
                1,
            );
            let disable_alice = access_change(
                bob_id,
                &alice,
                Some(alice_id),
                nervix_models::UserAccessStatus::Disabled,
                CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000302")
                    .assured("valid ref"),
                initial,
                2,
            );

            let t_alice = run_cmd(delete_bob);
            let t_bob = run_cmd(disable_alice);
            let r_alice = t_alice.join().assured("alice delete finished");
            let r_bob = t_bob.join().assured("bob disable finished");

            let final_state = applied.read();
            let enabled_count = final_state
                .users
                .values()
                .filter(|user| user.record.status == nervix_models::UserAccessStatus::Enabled)
                .count();
            assert_eq!(enabled_count, 1, "at least one enabled user remains");
            if r_alice == ConsensusResponse::Applied {
                assert!(matches!(
                    r_bob,
                    ConsensusResponse::Conflict(
                        crate::ConsensusConflict::UserAccessAuthenticationSuperseded
                    )
                ));
                assert!(!final_state.users.contains_key(&bob));
                assert!(alice_session.while_current(|| ()).is_some());
                assert!(bob_session.while_current(|| ()).is_none());
            } else {
                assert_eq!(r_bob, ConsensusResponse::Applied);
                assert!(matches!(
                    r_alice,
                    ConsensusResponse::Conflict(
                        crate::ConsensusConflict::UserAccessAuthenticationSuperseded
                    )
                ));
                assert!(final_state.users.contains_key(&bob));
                assert!(bob_session.while_current(|| ()).is_some());
                assert!(alice_session.while_current(|| ()).is_none());
            }
        });
    }

    #[test]
    fn shuttle_skipped_disable_and_reenable_revokes_earlier_session_and_rejects_stale_bind() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            let admin = UserName::parse("admin").assured("valid user name");
            let sam = UserName::parse("sam").assured("valid user name");
            let original = CredentialRevision::at_revision(10);
            let reenabled = CredentialRevision::at_revision(12);
            let password =
                PasswordCredential::from_parts(1000, [3; 16], [3; 64]).assured("valid credential");
            let mut initial_state = StateMachineData {
                last_applied_log_id: Some(log_id(original)),
                ..StateMachineData::default()
            };
            let admin_id = initial_state
                .install_new_user(UserRecord {
                    name: admin.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("admin installs");
            let sam_id = initial_state
                .install_new_user(UserRecord {
                    name: sam.clone(),
                    password_credential: password,
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("sam installs");
            // Prepare a snapshot state that disabled sam at rev 11 and re-enabled sam at rev 12.
            let mut snapshot_state = initial_state.clone();
            snapshot_state.last_applied_log_id = Some(log_id(CredentialRevision::at_revision(11)));
            let disable_ref =
                CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000201")
                    .assured("valid ref");
            let enable_ref =
                CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000202")
                    .assured("valid ref");
            assert_eq!(
                apply_consensus_command(
                    &mut snapshot_state,
                    &access_change(
                        admin_id,
                        &sam,
                        Some(sam_id),
                        nervix_models::UserAccessStatus::Disabled,
                        disable_ref,
                        original,
                        1,
                    ),
                )
                .response,
                ConsensusResponse::Applied
            );
            snapshot_state.last_applied_log_id = Some(log_id(reenabled));
            assert_eq!(
                apply_consensus_command(
                    &mut snapshot_state,
                    &access_change(
                        admin_id,
                        &sam,
                        Some(sam_id),
                        nervix_models::UserAccessStatus::Enabled,
                        enable_ref,
                        original,
                        2,
                    ),
                )
                .response,
                ConsensusResponse::Applied
            );

            let applied = Arc::new(RwLock::new(initial_state));
            let sessions = Arc::new(CredentialSessions::default());
            let held = sessions
                .bind(&applied, sam_id, sam.clone(), original)
                .assured("sam signed in before snapshot");
            let waiter = thread::spawn({
                let held = held.clone();
                move || {
                    Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .assured("modeled runtime")
                        .block_on(held.revoked())
                }
            });
            let installer = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                move || {
                    let mut state = applied.write();
                    let preceding = std::mem::replace(&mut *state, snapshot_state);
                    sessions.publish(&state, &preceding);
                }
            });
            let racing_bind = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                let sam = sam.clone();
                move || sessions.bind(&applied, sam_id, sam, original)
            });

            installer.join().assured("snapshot published");
            let revoked = waiter.join().assured("waiter saw revocation");
            assert_eq!(revoked.command, None);
            if let Some(bound) = racing_bind.join().assured("racing bind finished") {
                assert!(bound.revocation().is_some());
                assert!(bound.while_current(|| ()).is_none());
            }
            assert!(held.while_current(|| ()).is_none());
            assert!(
                sessions
                    .bind(&applied, sam_id, sam.clone(), original)
                    .is_none()
            );
            assert!(
                sessions
                    .bind(&applied, sam_id, sam, reenabled)
                    .and_then(|fresh| fresh.while_current(|| ()))
                    .is_some()
            );
        });
    }

    #[test]
    fn shuttle_delete_and_recreate_revokes_former_account_session_and_rejects_stale_label_edit() {
        nervix_model_harness::shuttle::check_interleavings(|| {
            let admin = UserName::parse("admin").assured("valid user name");
            let sam = UserName::parse("sam").assured("valid user name");
            let original = CredentialRevision::at_revision(10);
            let recreated = CredentialRevision::at_revision(12);
            let password =
                PasswordCredential::from_parts(1000, [5; 16], [5; 64]).assured("valid credential");
            let mut initial_state = StateMachineData {
                last_applied_log_id: Some(log_id(original)),
                parameters: Some(nervix_models::ClusterParameterRecord {
                    revision: std::num::NonZeroU64::MIN,
                    values: nervix_models::ClusterParameterValues::default(),
                }),
                ..StateMachineData::default()
            };
            let admin_id = initial_state
                .install_new_user(UserRecord {
                    name: admin.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("admin installs");
            let sam_old_id = initial_state
                .install_new_user(UserRecord {
                    name: sam.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                })
                .assured("old sam installs");
            // Admit a label edit bound to old Sam before delete+recreate happens.
            let label_ref =
                CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000401")
                    .assured("valid ref");
            let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
            let admit_labels = ConsensusCommand::AdmitCommandExecution {
                execution: Box::new(CommandExecution::applying(
                    label_ref.clone(),
                    admin_id,
                    None,
                    [41; 32],
                    at,
                    CommandExecutionEffect::EditAdministrativeLabels {
                        target: nervix_models::AdministrativeLabelTarget::User(sam.clone()),
                        target_account: Some(sam_old_id),
                        authenticated_at: Some(original),
                        mutation: serde_json::from_value(
                            serde_json::json!({"team": {"set": "former"}}),
                        )
                        .assured("valid label mutation"),
                        outcome: None,
                    },
                )),
                mutation_domains: BTreeSet::new(),
                policy: CommandExecutionAdmissionPolicy::at(at, Duration::from_secs(60), 8),
            };
            assert_eq!(
                apply_consensus_command(&mut initial_state, &admit_labels).response,
                ConsensusResponse::Applied
            );

            // Snapshot deletes old Sam at rev 11 and creates new Sam with the same password at rev 12.
            let mut snapshot_state = initial_state.clone();
            snapshot_state.last_applied_log_id = Some(log_id(CredentialRevision::at_revision(11)));
            assert_eq!(
                apply_consensus_command(
                    &mut snapshot_state,
                    &delete_user_command(
                        admin_id,
                        &sam,
                        Some(sam_old_id),
                        CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000402")
                            .assured("valid ref"),
                        original,
                        1,
                    ),
                )
                .response,
                ConsensusResponse::Applied
            );
            snapshot_state.last_applied_log_id = Some(log_id(recreated));
            assert_eq!(
                apply_consensus_command(
                    &mut snapshot_state,
                    &create_user_command(
                        admin_id,
                        &sam,
                        password,
                        CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000403")
                            .assured("valid ref"),
                        original,
                        2,
                    ),
                )
                .response,
                ConsensusResponse::Applied
            );
            let sam_new_id = snapshot_state
                .users
                .get(&sam)
                .assured("new sam exists")
                .account_id;
            assert_ne!(sam_new_id, sam_old_id);

            let applied = Arc::new(RwLock::new(initial_state));
            let sessions = Arc::new(CredentialSessions::default());
            let held_old = sessions
                .bind(&applied, sam_old_id, sam.clone(), original)
                .assured("old sam signed in");
            let installer = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                move || {
                    let mut state = applied.write();
                    let preceding = std::mem::replace(&mut *state, snapshot_state);
                    sessions.publish(&state, &preceding);
                }
            });
            let racing_bind = thread::spawn({
                let applied = applied.clone();
                let sessions = sessions.clone();
                let sam = sam.clone();
                move || sessions.bind(&applied, sam_old_id, sam, original)
            });

            installer.join().assured("snapshot installed");
            if let Some(bound) = racing_bind.join().assured("racing bind finished") {
                assert!(bound.revocation().is_some());
                assert!(bound.while_current(|| ()).is_none());
            }
            assert!(held_old.while_current(|| ()).is_none());
            assert!(
                sessions
                    .bind(&applied, sam_old_id, sam.clone(), recreated)
                    .is_none(),
                "old account identity cannot bind to replacement account revision"
            );
            assert!(
                sessions
                    .bind(&applied, sam_new_id, sam.clone(), recreated)
                    .and_then(|fresh| fresh.while_current(|| ()))
                    .is_some()
            );

            // Executing the pending label edit bound to old Sam must not mutate new Sam.
            let mut state = applied.write();
            let apply_labels = apply_consensus_command(
                &mut state,
                &ConsensusCommand::EditAdministrativeLabels {
                    reference: label_ref,
                },
            );
            assert!(matches!(
                apply_labels.response,
                ConsensusResponse::Conflict(crate::ConsensusConflict::EntityLabels { .. })
            ));
            assert!(
                state
                    .users
                    .get(&sam)
                    .assured("new sam exists")
                    .record
                    .labels
                    .is_empty(),
                "replacement account kept empty labels"
            );
        });
    }
}
