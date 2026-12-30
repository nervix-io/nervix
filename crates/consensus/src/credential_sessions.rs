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
use nervix_models::{CommandExecutionReference, CredentialRevision, UserName};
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
            .field("user", self.user())
            .field("revision", &self.revision())
            .finish_non_exhaustive()
    }
}

impl UserAuthentication {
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
    users: Mutex<BTreeMap<UserName, StdWeak<CredentialSession>>>,
}

impl StoreInner {
    pub(super) fn authenticate_current_credential(
        &self,
        name: UserName,
        revision: CredentialRevision,
    ) -> Option<UserAuthentication> {
        self.credential_sessions
            .bind(&self.state_machine, name, revision)
    }
}

impl CredentialSessions {
    fn bind(
        &self,
        applied: &RwLock<StateMachineData>,
        name: UserName,
        revision: CredentialRevision,
    ) -> Option<UserAuthentication> {
        let state = applied.read();
        let user = state.users.get(&name)?;
        if user.record.status != nervix_models::UserAccessStatus::Enabled
            || !user.credential_revision.matches(Some(revision))
        {
            return None;
        }
        // Register while retaining the same applied-state read used to verify the revision. The
        // publication writer updates this map before releasing its write lock.
        let mut users = self.users.lock();
        let slot = users.entry(name.clone()).or_default();
        if let Some(session) = slot.upgrade() {
            return Some(UserAuthentication(session));
        }
        let session = StdArc::new(CredentialSession {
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
        for name in state.users.changed_keys(&preceding.users) {
            let user = state.users.get(name);
            let Some(session) = users.get(name).and_then(StdWeak::upgrade) else {
                users.remove(name);
                continue;
            };
            if user.is_some_and(|user| {
                user.record.status == nervix_models::UserAccessStatus::Enabled
                    && user.credential_revision.matches(Some(session.revision))
            }) {
                continue;
            }
            users.remove(name);
            let command = match user.and_then(|user| user.credential_change.as_ref()) {
                Some(change) if change.replaced.matches(Some(session.revision)) => {
                    Some(change.reference.clone())
                }
                _ => None,
            };
            session
                .ended
                .send_replace(Some(CredentialRevocation { command }));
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
        name: &UserName,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let credential = PasswordCredential::from_parts(1000, [seed; 16], [seed; 64])
            .assured("the model uses valid credential records");
        let execution = CommandExecution::applying(
            reference,
            name.clone(),
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::SetUserPassword {
                name: name.clone(),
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
            state.install_user(UserRecord {
                name: name.clone(),
                password_credential: password,
                labels: EntityLabels::default(),
                status: nervix_models::UserAccessStatus::Enabled,
            });
            let applied = Arc::new(RwLock::new(state));
            let sessions = Arc::new(CredentialSessions::default());
            let established = sessions
                .bind(&applied, name.clone(), original)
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
                let change = password_change(&name, first.clone(), original, 2);
                let later = password_change(&name, second, replacement, 3);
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
                move || sessions.bind(&applied, name, original)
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
            assert!(sessions.bind(&applied, name.clone(), original).is_none());
            assert!(
                sessions
                    .bind(&applied, name, current)
                    .and_then(|new| new.while_current(|| ()))
                    .is_some()
            );
        });
    }

    fn access_change(
        actor: &UserName,
        target: &UserName,
        status: nervix_models::UserAccessStatus,
        reference: CommandExecutionReference,
        authenticated_at: CredentialRevision,
        seed: u8,
    ) -> ConsensusCommand {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let execution = CommandExecution::applying(
            reference,
            actor.clone(),
            None,
            [seed; 32],
            at,
            CommandExecutionEffect::SetUserAccess {
                name: target.clone(),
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
            for name in [&alice, &bob] {
                state.install_user(UserRecord {
                    name: name.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                });
            }
            let applied = Arc::new(RwLock::new(state));
            let sessions = Arc::new(CredentialSessions::default());
            let next_rev = Arc::new(Mutex::new(11_u64));
            let alice_session = sessions
                .bind(&applied, alice.clone(), initial)
                .assured("alice signed in");
            let bob_session = sessions
                .bind(&applied, bob.clone(), initial)
                .assured("bob signed in");

            let run_disable = |actor: UserName, target: UserName, ref_hex: &str, seed: u8| {
                let applied = applied.clone();
                let sessions = sessions.clone();
                let next_rev = next_rev.clone();
                let reference =
                    CommandExecutionReference::parse(ref_hex).assured("valid execution reference");
                let cmd = access_change(
                    &actor,
                    &target,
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
                alice.clone(),
                bob.clone(),
                "018bcfe5-6800-7000-8000-000000000101",
                1,
            );
            let t_bob = run_disable(
                bob.clone(),
                alice.clone(),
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
            for name in [&admin, &sam] {
                initial_state.install_user(UserRecord {
                    name: name.clone(),
                    password_credential: password.clone(),
                    labels: EntityLabels::default(),
                    status: nervix_models::UserAccessStatus::Enabled,
                });
            }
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
                        &admin,
                        &sam,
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
                        &admin,
                        &sam,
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
                .bind(&applied, sam.clone(), original)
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
                move || sessions.bind(&applied, sam, original)
            });

            installer.join().assured("snapshot published");
            let revoked = waiter.join().assured("waiter saw revocation");
            assert_eq!(revoked.command, None);
            if let Some(bound) = racing_bind.join().assured("racing bind finished") {
                assert!(bound.revocation().is_some());
                assert!(bound.while_current(|| ()).is_none());
            }
            assert!(held.while_current(|| ()).is_none());
            assert!(sessions.bind(&applied, sam.clone(), original).is_none());
            assert!(
                sessions
                    .bind(&applied, sam, reenabled)
                    .and_then(|fresh| fresh.while_current(|| ()))
                    .is_some()
            );
        });
    }
}
