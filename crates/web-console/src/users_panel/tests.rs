//! Owner unit tests and registered Bolero property for the web console Users panel.
//!
//! Layer: test harness.
//! - **Owns.** Deterministic tests for Users panel drafts, keyset pagination, signal state
//!   transitions, sequence fencing, sign-out secret cleanup, and the registered Bolero property
//!   over canonical Plexus rendering and password masking.
//! - **Depends on.** `users_panel::draft`, `users_panel::state`, `create_dialog`, Plexus statement
//!   parsing, and `bolero`.
//! - **Must not know.** Live WebSockets, server storage, or password hashing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns Users panel unit tests and Bolero property")
)]

use std::num::NonZeroU64;

use leptos::prelude::*;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    CommandDisposition, CommandOutcome, OutcomeOrigin, PasswordProfileRefusal,
};
use nervix_models::{
    CommandExecutionReference, CurrentUserInspection, DeleteUser, EntityLabelLimits,
    EntityLabelPolicy, EntityLabels, InspectionFormat, LabelAssignment, LabelKey, SetUserAccess,
    SetUserPassword, ShowUsers, Statement, UserAccessStatus, UserCreateDeclaration,
    UserDescription, UserDirectoryEntry, UserDirectoryPage, UserDirectoryPageRequest,
    UserInspection, UserInspectionRefusal, UserInspectionRefused, UserName,
};
use nervix_plexus::statement::parse_statement;

use super::{
    draft::{
        MASKED_PASSWORD_PREVIEW, ReplUserEffect, UsersActionDraft, UsersActionKind,
        UsersDraftError, UsersPageSize, UsersPageStack, UsersRecoveryDraft,
        classify_repl_user_mutation, describe_user_statement, show_create_user_statement,
        show_current_user_statement,
    },
    state::{DirectoryLoad, UserDetailLoad, UsersActionProgress, UsersSignals},
};
use crate::{
    CommandPurpose, ConsoleRequest, TermLineHistory, command_execution_reference,
    request_handoff::request_handoff,
};

fn user(name: &str) -> UserName {
    UserName::parse(name).assured("fixture user name is canonical")
}

fn label_policy() -> EntityLabelPolicy {
    EntityLabelPolicy {
        revision: NonZeroU64::MIN,
        limits: EntityLabelLimits {
            count: 32,
            key_bytes: 128,
            value_bytes: 1024,
            bytes: 16384,
        },
    }
}

fn sample_labels(entries: &[(&str, &str)]) -> EntityLabels {
    let assignments = entries
        .iter()
        .map(|(key, value)| LabelAssignment {
            key: LabelKey::try_from((*key).to_owned()).assured("fixture label key is valid"),
            value: (*value).to_owned(),
        })
        .collect::<Vec<_>>();
    EntityLabels::try_from(assignments).assured("fixture label keys are unique")
}

fn outcome_with(
    disposition: CommandDisposition,
    message: &str,
    user_inspection: Option<UserInspection>,
) -> CommandOutcome {
    CommandOutcome {
        entity_labels: None,
        node_inspection: None,
        execution_reference: command_execution_reference(),
        origin: OutcomeOrigin::Executed,
        disposition,
        message: message.to_owned(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        resource: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: user_inspection.map(Box::new),
    }
}

#[test]
fn page_size_and_stack_enforce_bounds_and_ignore_stale_pages() {
    assert_eq!(
        UsersPageSize::parse("0").unwrap_err().current_context(),
        &UsersDraftError::InvalidPageSize
    );
    assert_eq!(
        UsersPageSize::parse("").unwrap_err().current_context(),
        &UsersDraftError::InvalidPageSize
    );
    assert_eq!(
        UsersPageSize::parse("abc").unwrap_err().current_context(),
        &UsersDraftError::InvalidPageSize
    );
    let size = UsersPageSize::parse(" 10 ").assured("10 is positive");
    assert_eq!(size.get(), 10);
    assert_eq!(
        size.show_users_statement(None),
        "SHOW USERS LIMIT 10 FORMAT TEXT;"
    );
    assert_eq!(
        size.show_users_statement(Some(user("bob"))),
        "SHOW USERS LIMIT 10 AFTER bob FORMAT TEXT;"
    );

    let mut stack = UsersPageStack::default();
    assert_eq!(stack.page_number(), 1);
    assert!(!stack.can_prev());
    assert!(!stack.can_next());
    assert_eq!(stack.step_next(), None);
    assert_eq!(stack.step_prev(), None);

    // Stale load for another page index is ignored.
    stack.apply_loaded(1, Some(user("stale")));
    assert!(!stack.can_next());

    stack.apply_loaded(0, Some(user("bob")));
    assert!(stack.can_next());
    assert_eq!(stack.step_next(), Some((1, Some(user("bob")))));
    assert_eq!(stack.page_number(), 2);
    assert!(stack.can_prev());
    assert!(!stack.can_next());

    stack.apply_loaded(1, Some(user("dave")));
    assert_eq!(stack.step_next(), Some((2, Some(user("dave")))));
    assert_eq!(stack.page_number(), 3);

    assert_eq!(stack.step_prev(), Some((1, Some(user("bob")))));
    // Re-stepping forward from page 2 truncates the obsolete page 3 cursor.
    stack.apply_loaded(1, Some(user("carol")));
    assert_eq!(stack.step_next(), Some((2, Some(user("carol")))));
    assert_eq!(stack.current_after(), Some(user("carol")));

    stack.reset_to_first();
    assert_eq!(stack.page_number(), 1);
    assert_eq!(stack.current_after(), None);
    assert!(!stack.can_prev());
    assert!(!stack.can_next());
}

#[test]
fn action_drafts_mask_passwords_describe_impact_and_validate_inputs() {
    let alice = user("alice");
    let bob = user("bob");

    let mut draft = UsersActionDraft::new(alice.clone(), UsersActionKind::ChangePassword);
    assert_eq!(
        draft.submission().unwrap_err().current_context(),
        &UsersDraftError::PasswordRequired
    );
    draft.password = "super-secret-value-991".to_owned();
    let preview = draft.masked_preview().assured("masked preview renders");
    assert_eq!(preview, "ALTER USER alice SET PASSWORD '********';");
    assert!(!preview.contains("super-secret-value-991"));
    assert!(!format!("{draft:?}").contains("super-secret-value-991"));

    let submission = draft.submission().assured("submission builds");
    assert_eq!(submission.presentation, preview);
    assert!(!format!("{submission:?}").contains("super-secret-value-991"));
    assert!(submission.query.contains("super-secret-value-991"));

    draft.clear_secret();
    assert!(draft.password.is_empty());

    let self_impact = draft.impact(Some(&alice));
    assert!(self_impact.is_self);
    assert!(
        self_impact
            .session_impact
            .contains("including this console")
    );
    let other_impact = draft.impact(Some(&bob));
    assert!(!other_impact.is_self);
    assert!(
        other_impact
            .session_impact
            .contains("Other accounts stay connected")
    );

    let disable = UsersActionDraft::new(alice.clone(), UsersActionKind::Disable);
    let disable_impact = disable.impact(Some(&bob));
    assert!(disable_impact.heading.contains("temporary"));
    assert!(
        disable_impact
            .permanence_note
            .assured("disable explains temporary suspension")
            .contains("temporary")
    );

    let enable = UsersActionDraft::new(alice.clone(), UsersActionKind::Enable);
    let enable_impact = enable.impact(Some(&bob));
    assert!(enable_impact.session_impact.contains("sign in again"));

    let delete = UsersActionDraft::new(alice, UsersActionKind::Delete);
    let delete_impact = delete.impact(Some(&bob));
    let permanence = delete_impact
        .permanence_note
        .assured("delete contrasts permanent removal with Disable");
    assert!(permanence.contains("permanent"));
    assert!(permanence.contains("Disable"));

    let mut recovery = UsersRecoveryDraft::default();
    assert_eq!(
        recovery.submission().unwrap_err().current_context(),
        &UsersDraftError::InvalidExecutionReference
    );
    recovery.execution_reference = command_execution_reference().to_string();
    recovery.target = "not a valid user".to_owned();
    assert_eq!(
        recovery.submission().unwrap_err().current_context(),
        &UsersDraftError::InvalidUserName
    );
    recovery.target = "alice".to_owned();
    recovery.kind = UsersActionKind::ChangePassword;
    assert_eq!(
        recovery.submission().unwrap_err().current_context(),
        &UsersDraftError::PasswordRequired
    );
    recovery.password = "recover-secret-992".to_owned();
    assert!(!format!("{recovery:?}").contains("recover-secret-992"));
    let recovered = recovery.submission().assured("recovery submission builds");
    assert_eq!(
        recovered
            .explicit_reference
            .as_ref()
            .map(ToString::to_string),
        Some(recovery.execution_reference.clone())
    );
    assert!(!recovered.presentation.contains("recover-secret-992"));
    recovery.clear_all();
    assert!(recovery.password.is_empty());
    assert!(recovery.execution_reference.is_empty());
    assert!(recovery.target.is_empty());
}

#[test]
fn repl_mutation_classifier_tracks_user_edits_and_ignores_reads_or_other_entities() {
    assert_eq!(
        classify_repl_user_mutation("CREATE USER alice WITH PASSWORD 'pw';"),
        ReplUserEffect::Mutated {
            password_changed: None
        }
    );
    assert_eq!(
        classify_repl_user_mutation("ALTER USER alice SET PASSWORD 'pw';"),
        ReplUserEffect::Mutated {
            password_changed: Some(user("alice"))
        }
    );
    assert_eq!(
        classify_repl_user_mutation("ALTER USER alice DISABLE;"),
        ReplUserEffect::Mutated {
            password_changed: None
        }
    );
    assert_eq!(
        classify_repl_user_mutation("ALTER USER alice ENABLE;"),
        ReplUserEffect::Mutated {
            password_changed: None
        }
    );
    assert_eq!(
        classify_repl_user_mutation("DELETE USER alice;"),
        ReplUserEffect::Mutated {
            password_changed: None
        }
    );
    assert_eq!(
        classify_repl_user_mutation("SET LABELS ON USER alice { 'team' = 'ops' };"),
        ReplUserEffect::Mutated {
            password_changed: None
        }
    );
    assert_eq!(
        classify_repl_user_mutation("SET LABELS ON DOMAIN orders { 'team' = 'ops' };"),
        ReplUserEffect::None
    );
    assert_eq!(
        classify_repl_user_mutation("SHOW USERS LIMIT 10;"),
        ReplUserEffect::None
    );
    assert_eq!(
        classify_repl_user_mutation("not plexus"),
        ReplUserEffect::None
    );
    assert_eq!(
        show_current_user_statement(),
        "SHOW CURRENT USER FORMAT TEXT;"
    );
    assert_eq!(
        describe_user_statement(&user("alice")),
        "DESCRIBE USER alice FORMAT TEXT;"
    );
    assert_eq!(
        show_create_user_statement(&user("alice")),
        "SHOW CREATE USER alice FORMAT TEXT;"
    );
}

#[test]
fn users_signals_fence_stale_reads_handle_missing_targets_and_wipe_state_on_sign_out() {
    Owner::new().with(|| {
        let users = UsersSignals::new();
        let terminal = RwSignal::new(TermLineHistory::default());
        let tx_status = RwSignal::new(None);
        let (sender, mut receiver) = request_handoff();
        let request_tx = RwSignal::new(Some(sender));

        // Panel stays idle and emits nothing until explicitly opened.
        assert!(!users.open.get_untracked());
        assert!(receiver.try_take().is_none());
        assert!(users.prepare_refresh_if_open().is_empty());

        users.open_panel(request_tx);
        assert!(users.open.get_untracked());
        let first_current = receiver
            .try_take()
            .assured("open_panel queues SHOW CURRENT USER");
        let first_dir = receiver.try_take().assured("open_panel queues SHOW USERS");

        // Trigger a second refresh so the earlier sequences become stale.
        users.refresh_all(request_tx);
        let second_current = receiver
            .try_take()
            .assured("refresh_all queues a newer SHOW CURRENT USER");
        let second_dir = receiver
            .try_take()
            .assured("refresh_all queues a newer SHOW USERS");

        let extract_purpose = |request: ConsoleRequest| match request {
            ConsoleRequest::Command {
                purpose: CommandPurpose::Users(purpose),
                ..
            } => purpose,
            _ => panic!("expected a Users panel command request"),
        };

        // Stale current-user reply must be ignored.
        let stale_current = outcome_with(
            CommandDisposition::Completed {
                already_existed: false,
            },
            "stale",
            Some(UserInspection::CurrentUser(CurrentUserInspection {
                current_user: user("stale"),
            })),
        );
        assert!(
            users
                .handle_outcome(extract_purpose(first_current), stale_current, terminal)
                .is_empty()
        );
        assert_eq!(users.current_user.get_untracked(), None);

        // Fresh current-user reply selects alice and requests her detail.
        let fresh_current = outcome_with(
            CommandDisposition::Completed {
                already_existed: false,
            },
            "alice",
            Some(UserInspection::CurrentUser(CurrentUserInspection {
                current_user: user("alice"),
            })),
        );
        let detail_requests =
            users.handle_outcome(extract_purpose(second_current), fresh_current, terminal);
        assert_eq!(users.current_user.get_untracked(), Some(user("alice")));
        assert_eq!(users.selected_user.get_untracked(), Some(user("alice")));
        assert_eq!(detail_requests.len(), 2);

        // Merge DESCRIBE USER and SHOW CREATE USER into one ready view.
        let labels = sample_labels(&[("team", "Platform")]);
        let description = UserDescription::new(
            user("alice"),
            UserAccessStatus::Enabled,
            12,
            labels.clone(),
            label_policy(),
        )
        .assured("valid description");
        let declaration = UserCreateDeclaration::new(
            user("alice"),
            UserAccessStatus::Enabled,
            12,
            labels,
            label_policy(),
        )
        .assured("valid create declaration");

        let mut iter = detail_requests.into_iter();
        let describe_purpose = extract_purpose(iter.next().assured("describe request"));
        let create_purpose = extract_purpose(iter.next().assured("show create request"));
        assert!(
            users
                .handle_outcome(
                    describe_purpose,
                    outcome_with(
                        CommandDisposition::Completed {
                            already_existed: false,
                        },
                        "ok",
                        Some(UserInspection::Description(description.clone())),
                    ),
                    terminal,
                )
                .is_empty()
        );
        assert!(
            users
                .handle_outcome(
                    create_purpose,
                    outcome_with(
                        CommandDisposition::Completed {
                            already_existed: false,
                        },
                        "ok",
                        Some(UserInspection::CreateDeclaration(declaration.clone())),
                    ),
                    terminal,
                )
                .is_empty()
        );
        assert_eq!(
            users.detail.get_untracked(),
            UserDetailLoad::Ready {
                name: user("alice"),
                description: Some(description),
                create_declaration: Some(declaration),
                refusal: None,
            }
        );

        // Stale directory reply is ignored; fresh page populates known names.
        let stale_page = UserDirectoryPage::new(
            1,
            vec![UserDirectoryEntry {
                name: user("stale"),
                status: UserAccessStatus::Disabled,
            }],
            None,
        )
        .assured("valid stale page");
        assert!(
            users
                .handle_outcome(
                    extract_purpose(first_dir),
                    outcome_with(
                        CommandDisposition::Completed {
                            already_existed: false,
                        },
                        "stale",
                        Some(UserInspection::Directory(stale_page)),
                    ),
                    terminal,
                )
                .is_empty()
        );
        assert!(matches!(
            users.directory.get_untracked(),
            DirectoryLoad::Loading
        ));

        let fresh_page = UserDirectoryPage::new(
            12,
            vec![
                UserDirectoryEntry {
                    name: user("alice"),
                    status: UserAccessStatus::Enabled,
                },
                UserDirectoryEntry {
                    name: user("bob"),
                    status: UserAccessStatus::Disabled,
                },
            ],
            None,
        )
        .assured("valid fresh page");
        assert!(
            users
                .handle_outcome(
                    extract_purpose(second_dir),
                    outcome_with(
                        CommandDisposition::Completed {
                            already_existed: false,
                        },
                        "ok",
                        Some(UserInspection::Directory(fresh_page)),
                    ),
                    terminal,
                )
                .is_empty()
        );
        assert_eq!(users.known_user_names(), vec![user("alice"), user("bob")]);

        // Missing user detail switches to Missing and refreshes the directory.
        users.select_user(user("bob"), request_tx);
        let bob_describe = extract_purpose(receiver.try_take().assured("bob describe"));
        let _bob_create = receiver.try_take().assured("bob show create");
        let missing_follow_up = users.handle_outcome(
            bob_describe,
            outcome_with(
                CommandDisposition::Failed,
                "user 'bob' does not exist",
                Some(UserInspection::Refused(UserInspectionRefused {
                    reason: UserInspectionRefusal::UserNotFound,
                    detail: Some("user 'bob' does not exist".to_owned()),
                })),
            ),
            terminal,
        );
        assert_eq!(missing_follow_up.len(), 1);
        assert!(matches!(
            users.detail.get_untracked(),
            UserDetailLoad::Missing { name, .. } if name == user("bob")
        ));

        // Password-profile refusal wipes the transient password immediately.
        users.begin_action(user("alice"), UsersActionKind::ChangePassword);
        users.action_draft.update(|slot| {
            if let Some(draft) = slot.as_mut() {
                draft.password = "weak-pw-secret".to_owned();
            }
        });
        users.submit_active_action(request_tx, terminal, tx_status);
        let pw_purpose = extract_purpose(receiver.try_take().assured("password change request"));
        users.connection_lost();
        assert!(matches!(
            users.action_progress.get_untracked(),
            UsersActionProgress::QueuedReconnect { .. }
        ));
        assert!(
            users
                .handle_outcome(
                    pw_purpose,
                    outcome_with(
                        CommandDisposition::PasswordProfileRefused(
                            PasswordProfileRefusal::TooShort,
                        ),
                        "password is too short",
                        None,
                    ),
                    terminal,
                )
                .is_empty()
        );
        assert!(
            users.action_draft.with_untracked(|slot| slot
                .as_ref()
                .is_some_and(|draft| draft.password.is_empty()))
        );
        assert!(matches!(
            users.action_progress.get_untracked(),
            UsersActionProgress::Failed { .. }
        ));

        // Cancellation after admission leaves an Uncertain status with the execution reference
        // visible and wipes the secret.
        users.action_draft.update(|slot| {
            if let Some(draft) = slot.as_mut() {
                draft.password = "uncertain-secret-999".to_owned();
            }
        });
        users.submit_active_action(request_tx, terminal, tx_status);
        let uncertain_purpose = extract_purpose(
            receiver
                .try_take()
                .assured("second password change request"),
        );
        users.fail_request(
            uncertain_purpose,
            "cancelled after admission".to_owned(),
            true,
            terminal,
        );
        assert!(matches!(
            users.action_progress.get_untracked(),
            UsersActionProgress::Uncertain { .. }
        ));
        assert!(
            users.action_draft.with_untracked(|slot| slot
                .as_ref()
                .is_some_and(|draft| draft.password.is_empty()))
        );

        // Sign-out clears every panel view, secret, and pending state.
        users.recover_open.set(true);
        users.recover_draft.update(|draft| {
            draft.execution_reference = command_execution_reference().to_string();
            draft.target = "alice".to_owned();
            draft.password = "recover-secret-to-wipe".to_owned();
        });
        users.clear_for_sign_out();
        assert!(!users.open.get_untracked());
        assert_eq!(users.current_user.get_untracked(), None);
        assert_eq!(users.selected_user.get_untracked(), None);
        assert_eq!(users.directory.get_untracked(), DirectoryLoad::Idle);
        assert_eq!(users.detail.get_untracked(), UserDetailLoad::Empty);
        assert!(users.action_draft.get_untracked().is_none());
        assert!(!users.recover_open.get_untracked());
        assert!(
            users
                .recover_draft
                .with_untracked(|draft| draft.password.is_empty() && draft.target.is_empty())
        );

        // Closing the panel also clears drafts cleanly without requiring a browser DOM.
        users.open.set(true);
        users.begin_action(user("alice"), UsersActionKind::Disable);
        users.close_panel();
        assert!(!users.open.get_untracked());
        assert!(users.action_draft.get_untracked().is_none());
    });
}

#[test]
fn users_signals_cover_paging_mutations_and_recovery_outcomes() {
    Owner::new().with(|| {
        let users = UsersSignals::new();
        let terminal = RwSignal::new(TermLineHistory::default());
        let tx_status = RwSignal::new(None);
        let (sender, mut receiver) = request_handoff();
        let request_tx = RwSignal::new(Some(sender));

        let extract_purpose = |request: ConsoleRequest| match request {
            ConsoleRequest::Command {
                purpose: CommandPurpose::Users(purpose),
                ..
            } => purpose,
            _ => panic!("expected a Users panel command request"),
        };

        users.open_panel(request_tx);
        let _cur = receiver.try_take().assured("current user");
        let dir0 = extract_purpose(receiver.try_take().assured("page 1"));
        let page1 = UserDirectoryPage::new(
            20,
            vec![
                UserDirectoryEntry {
                    name: user("alice"),
                    status: UserAccessStatus::Enabled,
                },
                UserDirectoryEntry {
                    name: user("bob"),
                    status: UserAccessStatus::Enabled,
                },
            ],
            Some(user("bob")),
        )
        .assured("valid page 1");
        let initial_detail = users.handle_outcome(
            dir0,
            outcome_with(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "ok",
                Some(UserInspection::Directory(page1)),
            ),
            terminal,
        );
        assert_eq!(initial_detail.len(), 2);

        // Paging forward, backward, resetting to first page, and resizing page size.
        users.next_page(request_tx);
        let dir1 = extract_purpose(receiver.try_take().assured("page 2"));
        assert_eq!(users.page_stack.get_untracked().page_number(), 2);
        let page2 = UserDirectoryPage::new(
            20,
            vec![UserDirectoryEntry {
                name: user("carol"),
                status: UserAccessStatus::Disabled,
            }],
            None,
        )
        .assured("valid page 2");
        assert!(
            users
                .handle_outcome(
                    dir1,
                    outcome_with(
                        CommandDisposition::Completed {
                            already_existed: false,
                        },
                        "ok",
                        Some(UserInspection::Directory(page2)),
                    ),
                    terminal,
                )
                .is_empty()
        );
        users.prev_page(request_tx);
        assert!(receiver.try_take().is_some());
        assert_eq!(users.page_stack.get_untracked().page_number(), 1);
        users.first_page(request_tx);
        assert!(receiver.try_take().is_some());
        users.set_page_size(UsersPageSize::parse("5").assured("valid size"), request_tx);
        assert!(receiver.try_take().is_some());
        assert_eq!(users.page_size.get_untracked().get(), 5);

        // Unchanged disable outcome records unchanged=true and prepares refresh.
        users.begin_action(user("carol"), UsersActionKind::Disable);
        users.submit_active_action(request_tx, terminal, tx_status);
        let disable_purpose = extract_purpose(receiver.try_take().assured("disable"));
        let follow_up = users.handle_outcome(
            disable_purpose,
            outcome_with(
                CommandDisposition::Unchanged,
                "user 'carol' is already disabled",
                None,
            ),
            terminal,
        );
        assert!(!follow_up.is_empty());
        assert!(matches!(
            users.action_progress.get_untracked(),
            UsersActionProgress::Completed {
                unchanged: true,
                ..
            }
        ));

        // UserNotFound action outcome switches selected user to Missing and refreshes directory.
        users.selected_user.set(Some(user("dave")));
        users.begin_action(user("dave"), UsersActionKind::Enable);
        users.submit_active_action(request_tx, terminal, tx_status);
        let missing_purpose = extract_purpose(receiver.try_take().assured("enable missing"));
        let missing_follow_up = users.handle_outcome(
            missing_purpose,
            outcome_with(
                CommandDisposition::UserNotFound(user("dave")),
                "user 'dave' does not exist",
                None,
            ),
            terminal,
        );
        assert_eq!(missing_follow_up.len(), 1);
        assert!(matches!(
            users.detail.get_untracked(),
            UserDetailLoad::Missing { name, .. } if name == user("dave")
        ));

        // Delete clears selected user and detail on completion.
        users.selected_user.set(Some(user("carol")));
        users.begin_action(user("carol"), UsersActionKind::Delete);
        users.submit_active_action(request_tx, terminal, tx_status);
        let delete_purpose = extract_purpose(receiver.try_take().assured("delete carol"));
        let delete_follow_up = users.handle_outcome(
            delete_purpose,
            outcome_with(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "deleted user 'carol'",
                None,
            ),
            terminal,
        );
        assert!(!delete_follow_up.is_empty());
        assert_eq!(users.selected_user.get_untracked(), None);
        assert_eq!(users.detail.get_untracked(), UserDetailLoad::Empty);

        // Self password change records last_self_password_change and returns no extra reads.
        users.current_user.set(Some(user("alice")));
        users.begin_action(user("alice"), UsersActionKind::ChangePassword);
        users.action_draft.update(|slot| {
            if let Some(draft) = slot.as_mut() {
                draft.password = "new-self-secret-998".to_owned();
            }
        });
        users.submit_active_action(request_tx, terminal, tx_status);
        let self_pw = extract_purpose(receiver.try_take().assured("self password change"));
        let self_follow_up = users.handle_outcome(
            self_pw,
            outcome_with(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "changed the password for user 'alice'",
                None,
            ),
            terminal,
        );
        assert!(self_follow_up.is_empty());
        assert_eq!(
            users.last_self_password_change.get_untracked(),
            Some(user("alice"))
        );

        // Explicit recovery toggles, submits under exact reference, handles refusal and completion,
        // and wipes the transient password every time.
        users.toggle_recover_form();
        assert!(users.recover_open.get_untracked());
        users.recover_draft.update(|draft| {
            draft.execution_reference = command_execution_reference().to_string();
            draft.target = "alice".to_owned();
            draft.kind = UsersActionKind::ChangePassword;
            draft.password = "recovered-secret-997".to_owned();
        });
        users.submit_recovery(request_tx, terminal, tx_status);
        let rec_refused = extract_purpose(receiver.try_take().assured("recover attempt 1"));
        users.mark_queued_reconnect(&rec_refused);
        assert!(matches!(
            users.recover_progress.get_untracked(),
            UsersActionProgress::QueuedReconnect { .. }
        ));
        assert!(
            users
                .handle_outcome(
                    rec_refused,
                    outcome_with(CommandDisposition::Failed, "conflicts by owner", None,),
                    terminal,
                )
                .is_empty()
        );
        assert!(
            users
                .recover_draft
                .with_untracked(|draft| draft.password.is_empty())
        );
        assert!(matches!(
            users.recover_progress.get_untracked(),
            UsersActionProgress::Failed { .. }
        ));

        users.recover_draft.update(|draft| {
            draft.password = "recovered-secret-997".to_owned();
        });
        users.submit_recovery(request_tx, terminal, tx_status);
        let rec_ok = extract_purpose(receiver.try_take().assured("recover attempt 2"));
        let rec_follow_up = users.handle_outcome(
            rec_ok,
            outcome_with(
                CommandDisposition::Completed {
                    already_existed: false,
                },
                "changed the password for user 'alice'",
                None,
            ),
            terminal,
        );
        assert!(!rec_follow_up.is_empty());
        assert!(
            users
                .recover_draft
                .with_untracked(|draft| draft.password.is_empty())
        );
        assert!(matches!(
            users.recover_progress.get_untracked(),
            UsersActionProgress::Completed {
                unchanged: false,
                ..
            }
        ));
        users.toggle_recover_form();
        assert!(!users.recover_open.get_untracked());
    });
}

fn generated_user_name(bytes: &[u8]) -> UserName {
    const FIRST: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_";
    const REST: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_";
    let mut name = String::new();
    let first = FIRST[usize::from(bytes[0]) % FIRST.len()];
    name.push(char::from(first));
    let extra = usize::from(bytes[1] % 10);
    for byte in &bytes[2..2 + extra] {
        name.push(char::from(REST[usize::from(*byte) % REST.len()]));
    }
    UserName::parse(&name).assured("generated user name follows Plexus identifier rules")
}

fn generated_action_kind(byte: u8) -> UsersActionKind {
    match byte % 4 {
        0 => UsersActionKind::ChangePassword,
        1 => UsersActionKind::Disable,
        2 => UsersActionKind::Enable,
        _ => UsersActionKind::Delete,
    }
}

fn generated_password(bytes: &[u8]) -> String {
    let variant = match bytes[0] % 6 {
        0 => "pw-simple",
        1 => "pw 'quoted' \"double\"",
        2 => "pw\\slash\\end",
        3 => "pw Δ🙂 unicode",
        4 => "pw $tag$dollar$tag$",
        _ => "pw with spaces !@#%^&*()",
    };
    format!("{variant}-{:02x}{:02x}", bytes[1], bytes[2])
}

fn generated_execution_reference(bytes: &[u8; 16]) -> CommandExecutionReference {
    let raw = format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:\
         02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        (bytes[6] & 0x0f) | 0x40,
        bytes[7],
        (bytes[8] & 0x3f) | 0x80,
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    );
    CommandExecutionReference::parse(raw).assured("generated UUID is a valid execution reference")
}

#[test]
fn bolero_users_panel_drafts_build_canonical_plexus_and_mask_secrets() {
    bolero::check!().with_type::<[u8; 96]>().for_each(|input| {
        // 1. Bounded directory page size and keyset cursor stack preserve canonical SHOW USERS.
        let limit_value = u64::from(input[0]).saturating_add(1);
        let page_size =
            UsersPageSize::parse(&limit_value.to_string()).assured("nonzero page size parses");
        assert_eq!(page_size.get(), limit_value);
        let cursor_a = generated_user_name(&input[1..13]);
        let cursor_b = generated_user_name(&input[13..25]);
        let after = (input[25] % 2 == 1).then(|| cursor_a.clone());
        let show_users_sql = page_size.show_users_statement(after.clone());
        let parsed_show =
            parse_statement(&show_users_sql).assured("canonical SHOW USERS statement reparses");
        assert_eq!(
            parsed_show,
            Statement::ShowUsers(ShowUsers {
                page: Some(UserDirectoryPageRequest {
                    limit: NonZeroU64::new(limit_value).assured("nonzero limit"),
                    after,
                }),
                format: InspectionFormat::Text,
            })
        );

        let mut stack = UsersPageStack::default();
        stack.apply_loaded(1, Some(cursor_b.clone()));
        assert!(!stack.can_next());
        stack.apply_loaded(0, Some(cursor_a.clone()));
        assert!(stack.can_next());
        assert_eq!(stack.step_next(), Some((1, Some(cursor_a.clone()))));
        assert_eq!(stack.page_number(), 2);
        assert_eq!(stack.current_after(), Some(cursor_a));
        stack.apply_loaded(1, Some(cursor_b.clone()));
        assert_eq!(stack.step_next(), Some((2, Some(cursor_b.clone()))));
        assert_eq!(stack.page_number(), 3);
        assert_eq!(stack.current_after(), Some(cursor_b));
        assert!(stack.step_prev().is_some());
        assert_eq!(stack.page_number(), 2);
        stack.reset_to_first();
        assert_eq!(stack.page_number(), 1);
        assert_eq!(stack.current_after(), None);

        // 2. Action drafts render canonical Plexus that reparses to the exact semantic Statement
        //    while keeping passwords completely absent from previews, presentations, and Debug.
        let target = generated_user_name(&input[26..38]);
        let kind = generated_action_kind(input[38]);
        assert_eq!(
            UsersActionKind::from_value_key(kind.value_key()),
            Some(kind)
        );
        let password = generated_password(&input[39..42]);
        assert_ne!(password, MASKED_PASSWORD_PREVIEW);

        let mut draft = UsersActionDraft::new(target.clone(), kind);
        draft.password = password.clone();
        let preview = draft.masked_preview().assured("masked preview renders");
        let submission = draft.submission().assured("action submission builds");
        assert_eq!(submission.presentation, preview);
        assert!(!preview.contains(&password));
        assert!(!format!("{draft:?}").contains(&password));
        assert!(!format!("{submission:?}").contains(&password));

        let reparsed = parse_statement(&submission.query)
            .assured("Users panel canonical Plexus statement reparses");
        let expected_statement = match kind {
            UsersActionKind::ChangePassword => Statement::SetUserPassword(SetUserPassword {
                name: target.clone(),
                password: password.clone(),
            }),
            UsersActionKind::Disable => Statement::SetUserAccess(SetUserAccess {
                name: target.clone(),
                status: UserAccessStatus::Disabled,
            }),
            UsersActionKind::Enable => Statement::SetUserAccess(SetUserAccess {
                name: target.clone(),
                status: UserAccessStatus::Enabled,
            }),
            UsersActionKind::Delete => Statement::DeleteUser(DeleteUser {
                name: target.clone(),
            }),
        };
        assert_eq!(reparsed, expected_statement);

        let expected_repl_effect = match kind {
            UsersActionKind::ChangePassword => ReplUserEffect::Mutated {
                password_changed: Some(target.clone()),
            },
            UsersActionKind::Disable | UsersActionKind::Enable | UsersActionKind::Delete => {
                ReplUserEffect::Mutated {
                    password_changed: None,
                }
            }
        };
        assert_eq!(
            classify_repl_user_mutation(&submission.query),
            expected_repl_effect
        );

        // 3. Recovery drafts preserve the exact execution reference and mask passwords identically.
        let mut uuid_bytes = [0u8; 16];
        uuid_bytes.copy_from_slice(&input[42..58]);
        let reference = generated_execution_reference(&uuid_bytes);
        let recovery = UsersRecoveryDraft {
            execution_reference: reference.to_string(),
            target: target.as_str().to_owned(),
            kind,
            password: password.clone(),
        };
        assert!(!format!("{recovery:?}").contains(&password));
        let recovery_submission = recovery.submission().assured("recovery submission builds");
        assert_eq!(recovery_submission.explicit_reference, Some(reference));
        assert_eq!(recovery_submission.presentation, preview);
        assert!(!format!("{recovery_submission:?}").contains(&password));
        let reparsed_recovery = parse_statement(&recovery_submission.query)
            .assured("recovery canonical Plexus statement reparses");
        assert_eq!(reparsed_recovery, expected_statement);
    });
}
