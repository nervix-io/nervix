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
        if !user.credential_revision.matches(Some(revision)) {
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
            if user.is_some_and(|user| user.credential_revision.matches(Some(session.revision))) {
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
}
