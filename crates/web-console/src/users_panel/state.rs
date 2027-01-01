//! Leptos signal owner and typed command-outcome routing for the web console Users panel.
//!
//! Layer: edges.
//! - **Owns.** The open/closed state, current signed-in user, loaded directory page, selected user
//!   detail, transient action and recovery drafts, and typed outcome transitions of the Users
//!   panel.
//! - **Depends on.** Typed user inspections and command dispositions from `nervix-client-wire` and
//!   `nervix-models`, the Users panel drafts, and the console request hand-off.
//! - **Must not know.** WebSocket transport internals, DOM rendering, password hashing, or server
//!   consensus storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "owns browser reactive state and typed command routing for the Users panel"
    )
)]

use leptos::prelude::*;
use meticulous::OptionExt as _;
use nervix_client_wire::{CommandDisposition, CommandOutcome, CommandRequest};
use nervix_models::{
    CommandExecutionReference, TransactionPosition, TransactionStatus, UserCreateDeclaration,
    UserDescription, UserDirectoryPage, UserInspection, UserInspectionRefusal, UserName,
};
#[cfg(target_arch = "wasm32")]
use nervix_recovery::Discarded as _;
#[cfg(target_arch = "wasm32")]
use web_sys::wasm_bindgen::JsCast as _;

use super::draft::{
    UsersActionDraft, UsersActionKind, UsersActionSubmission, UsersPageSize, UsersPageStack,
    UsersRecoveryDraft, describe_user_statement, show_create_user_statement,
    show_current_user_statement,
};
use crate::{
    ActiveTransaction, CommandPurpose, ConsoleRequest, SESSION_UNAVAILABLE, TermLine,
    TermLineHistory, command_execution_reference, command_outcome_lines,
    request_handoff::RequestSender,
};

/// Which Users panel command an in-flight `ConsoleRequest::Command` belongs to.
#[derive(Clone)]
pub(crate) enum UsersCommandPurpose {
    CurrentUser { sequence: u64 },
    Directory { sequence: u64, page_index: usize },
    Describe { sequence: u64, target: UserName },
    ShowCreate { sequence: u64, target: UserName },
    Action(UsersActionContext),
    Recover(UsersRecoverContext),
}

/// Metadata correlating one Users panel lifecycle mutation with its durable command outcome.
#[derive(Clone)]
pub(crate) struct UsersActionContext {
    pub(crate) attempt: u64,
    pub(crate) target: UserName,
    pub(crate) kind: UsersActionKind,
    pub(crate) is_self: bool,
    pub(crate) presentation: String,
    pub(crate) reference: CommandExecutionReference,
}

/// Metadata correlating an explicit execution-reference recovery request with its outcome.
#[derive(Clone)]
pub(crate) struct UsersRecoverContext {
    pub(crate) attempt: u64,
    pub(crate) presentation: String,
    pub(crate) reference: CommandExecutionReference,
}

/// Load state of the current keyset directory page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DirectoryLoad {
    Idle,
    Loading,
    Ready(UserDirectoryPage),
    Refused(String),
}

/// Load state of the selected user's detail pane (`DESCRIBE USER` + `SHOW CREATE USER`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UserDetailLoad {
    Empty,
    Loading(UserName),
    Ready {
        name: UserName,
        description: Option<UserDescription>,
        create_declaration: Option<UserCreateDeclaration>,
        refusal: Option<String>,
    },
    Missing {
        name: UserName,
        message: String,
    },
}

/// Progress of an active Users panel mutation or outcome recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UsersActionProgress {
    Idle,
    Submitting {
        reference: CommandExecutionReference,
    },
    QueuedReconnect {
        reference: CommandExecutionReference,
    },
    Uncertain {
        reference: CommandExecutionReference,
        detail: String,
    },
    Completed {
        reference: CommandExecutionReference,
        message: String,
        unchanged: bool,
    },
    Failed {
        reference: CommandExecutionReference,
        message: String,
    },
}

impl UsersActionProgress {
    pub(crate) fn is_pending(&self) -> bool {
        matches!(
            self,
            Self::Submitting { .. } | Self::QueuedReconnect { .. } | Self::Uncertain { .. }
        )
    }
}

/// Reactive state of the cluster-level Users panel.
#[derive(Clone, Copy)]
pub(crate) struct UsersSignals {
    pub(crate) open: RwSignal<bool>,
    pub(crate) current_user: RwSignal<Option<UserName>>,
    pub(crate) current_user_error: RwSignal<Option<String>>,
    pub(crate) directory: RwSignal<DirectoryLoad>,
    pub(crate) page_size: RwSignal<UsersPageSize>,
    pub(crate) page_stack: RwSignal<UsersPageStack>,
    pub(crate) selected_user: RwSignal<Option<UserName>>,
    pub(crate) detail: RwSignal<UserDetailLoad>,
    pub(crate) action_draft: RwSignal<Option<UsersActionDraft>>,
    pub(crate) action_validation: RwSignal<Option<String>>,
    pub(crate) action_progress: RwSignal<UsersActionProgress>,
    pub(crate) recover_open: RwSignal<bool>,
    pub(crate) recover_draft: RwSignal<UsersRecoveryDraft>,
    pub(crate) recover_validation: RwSignal<Option<String>>,
    pub(crate) recover_progress: RwSignal<UsersActionProgress>,
    current_user_seq: RwSignal<u64>,
    directory_seq: RwSignal<u64>,
    detail_seq: RwSignal<u64>,
    action_attempt: RwSignal<u64>,
    active_action_attempt: RwSignal<Option<u64>>,
    recover_attempt: RwSignal<u64>,
    active_recover_attempt: RwSignal<Option<u64>>,
    /// Non-secret canonical name set when a self-password change completed right before the server
    /// revoked the session, so the sign-in panel can state what happened honestly.
    pub(crate) last_self_password_change: RwSignal<Option<UserName>>,
}

impl UsersSignals {
    pub(crate) fn new() -> Self {
        Self {
            open: RwSignal::new(false),
            current_user: RwSignal::new(None),
            current_user_error: RwSignal::new(None),
            directory: RwSignal::new(DirectoryLoad::Idle),
            page_size: RwSignal::new(UsersPageSize::default()),
            page_stack: RwSignal::new(UsersPageStack::default()),
            selected_user: RwSignal::new(None),
            detail: RwSignal::new(UserDetailLoad::Empty),
            action_draft: RwSignal::new(None),
            action_validation: RwSignal::new(None),
            action_progress: RwSignal::new(UsersActionProgress::Idle),
            recover_open: RwSignal::new(false),
            recover_draft: RwSignal::new(UsersRecoveryDraft::default()),
            recover_validation: RwSignal::new(None),
            recover_progress: RwSignal::new(UsersActionProgress::Idle),
            current_user_seq: RwSignal::new(0),
            directory_seq: RwSignal::new(0),
            detail_seq: RwSignal::new(0),
            action_attempt: RwSignal::new(0),
            active_action_attempt: RwSignal::new(None),
            recover_attempt: RwSignal::new(0),
            active_recover_attempt: RwSignal::new(None),
            last_self_password_change: RwSignal::new(None),
        }
    }

    pub(crate) fn open_panel(self, request_tx: RwSignal<Option<RequestSender>>) {
        self.open.set(true);
        self.refresh_all(request_tx);
    }

    pub(crate) fn close_panel(self) {
        self.clear_action_draft();
        self.clear_recover_form();
        self.open.set(false);
        restore_focus("users-panel-button");
    }

    /// Clears every account view, pending action, and transient password on sign-out or loss of
    /// authentication. Advances all sequence counters so late replies from the ended session are
    /// discarded.
    pub(crate) fn clear_for_sign_out(self) {
        self.clear_action_draft();
        self.clear_recover_form();
        self.open.set(false);
        self.current_user.set(None);
        self.current_user_error.set(None);
        self.directory.set(DirectoryLoad::Idle);
        self.page_stack.set(UsersPageStack::default());
        self.selected_user.set(None);
        self.detail.set(UserDetailLoad::Empty);
        self.action_progress.set(UsersActionProgress::Idle);
        self.active_action_attempt.set(None);
        self.recover_progress.set(UsersActionProgress::Idle);
        self.active_recover_attempt.set(None);
        advance_counter(self.current_user_seq);
        advance_counter(self.directory_seq);
        advance_counter(self.detail_seq);
        advance_counter(self.action_attempt);
        advance_counter(self.recover_attempt);
    }

    /// Marks any pending mutation as queued until reconnect when the WebSocket drops.
    pub(crate) fn connection_lost(self) {
        self.action_progress.update(|progress| {
            if let UsersActionProgress::Submitting { reference } = progress {
                *progress = UsersActionProgress::QueuedReconnect {
                    reference: reference.clone(),
                };
            }
        });
        self.recover_progress.update(|progress| {
            if let UsersActionProgress::Submitting { reference } = progress {
                *progress = UsersActionProgress::QueuedReconnect {
                    reference: reference.clone(),
                };
            }
        });
    }

    /// Prepares the ordered read requests to refresh current user, directory page, and selected
    /// user detail. Used both by UI buttons and by the session loop after external mutations.
    pub(crate) fn prepare_refresh_all(self) -> Vec<ConsoleRequest> {
        let mut prepared = Vec::new();
        prepared.push(self.prepare_current_user());
        prepared.push(self.prepare_directory_page());
        if let Some(selected) = self.selected_user.get_untracked() {
            prepared.extend(self.prepare_user_detail(selected));
        }
        prepared
    }

    /// Prepares refresh requests only when the Users panel is currently open.
    pub(crate) fn prepare_refresh_if_open(self) -> Vec<ConsoleRequest> {
        if self.open.get_untracked() {
            self.prepare_refresh_all()
        } else {
            Vec::new()
        }
    }

    /// Refreshes the signed-in user, current directory page, and selected user detail via the UI
    /// request channel.
    pub(crate) fn refresh_all(self, request_tx: RwSignal<Option<RequestSender>>) {
        self.dispatch_reads(request_tx, self.prepare_refresh_all());
    }

    /// Known canonical user names currently visible on the loaded directory page.
    pub(crate) fn known_user_names(self) -> Vec<UserName> {
        self.directory.with(|load| match load {
            DirectoryLoad::Ready(page) => page
                .users()
                .iter()
                .map(|entry| entry.name.clone())
                .collect(),
            DirectoryLoad::Idle | DirectoryLoad::Loading | DirectoryLoad::Refused(_) => Vec::new(),
        })
    }

    pub(crate) fn select_user(self, name: UserName, request_tx: RwSignal<Option<RequestSender>>) {
        if !self
            .action_progress
            .with_untracked(UsersActionProgress::is_pending)
        {
            self.clear_action_draft();
            self.action_progress.set(UsersActionProgress::Idle);
        }
        self.selected_user.set(Some(name.clone()));
        let requests = self.prepare_user_detail(name);
        self.dispatch_reads(request_tx, requests);
    }

    pub(crate) fn set_page_size(
        self,
        size: UsersPageSize,
        request_tx: RwSignal<Option<RequestSender>>,
    ) {
        self.page_size.set(size);
        self.page_stack.update(UsersPageStack::reset_to_first);
        let request = self.prepare_directory_page();
        self.dispatch_reads(request_tx, vec![request]);
    }

    pub(crate) fn next_page(self, request_tx: RwSignal<Option<RequestSender>>) {
        let mut moved = false;
        self.page_stack.update(|stack| {
            moved = stack.step_next().is_some();
        });
        if moved {
            let request = self.prepare_directory_page();
            self.dispatch_reads(request_tx, vec![request]);
        }
    }

    pub(crate) fn prev_page(self, request_tx: RwSignal<Option<RequestSender>>) {
        let mut moved = false;
        self.page_stack.update(|stack| {
            moved = stack.step_prev().is_some();
        });
        if moved {
            let request = self.prepare_directory_page();
            self.dispatch_reads(request_tx, vec![request]);
        }
    }

    pub(crate) fn first_page(self, request_tx: RwSignal<Option<RequestSender>>) {
        self.page_stack.update(UsersPageStack::reset_to_first);
        let request = self.prepare_directory_page();
        self.dispatch_reads(request_tx, vec![request]);
    }

    pub(crate) fn begin_action(self, target: UserName, kind: UsersActionKind) {
        if self
            .action_progress
            .with_untracked(UsersActionProgress::is_pending)
        {
            return;
        }
        self.clear_action_draft();
        self.action_validation.set(None);
        self.action_progress.set(UsersActionProgress::Idle);
        self.action_draft
            .set(Some(UsersActionDraft::new(target, kind)));
    }

    pub(crate) fn cancel_action(self) {
        if self
            .action_progress
            .with_untracked(UsersActionProgress::is_pending)
        {
            return;
        }
        self.clear_action_draft();
    }

    pub(crate) fn clear_action_draft(self) {
        self.action_draft.update(|slot| {
            if let Some(draft) = slot.as_mut() {
                draft.clear_secret();
            }
            *slot = None;
        });
        self.action_validation.set(None);
    }

    pub(crate) fn toggle_recover_form(self) {
        let next = !self.recover_open.get_untracked();
        if !next {
            self.clear_recover_form();
        } else {
            self.recover_validation.set(None);
            self.recover_open.set(true);
        }
    }

    pub(crate) fn clear_recover_form(self) {
        self.recover_draft.update(UsersRecoveryDraft::clear_all);
        self.recover_validation.set(None);
        self.recover_open.set(false);
    }

    pub(crate) fn submit_active_action(
        self,
        request_tx: RwSignal<Option<RequestSender>>,
        terminal_lines: RwSignal<TermLineHistory>,
        transaction_status: RwSignal<Option<TransactionStatus>>,
    ) {
        if self
            .action_progress
            .with_untracked(UsersActionProgress::is_pending)
        {
            return;
        }
        let submission = self
            .action_draft
            .with_untracked(|draft| draft.as_ref().map(UsersActionDraft::submission));
        let Some(submission) = submission else {
            return;
        };
        let submission = match submission {
            Ok(submission) => submission,
            Err(error) => {
                self.action_validation
                    .set(Some(error.current_context().to_string()));
                return;
            }
        };
        self.action_validation.set(None);
        self.dispatch_action_submission(submission, request_tx, terminal_lines, transaction_status);
    }

    pub(crate) fn submit_recovery(
        self,
        request_tx: RwSignal<Option<RequestSender>>,
        terminal_lines: RwSignal<TermLineHistory>,
        transaction_status: RwSignal<Option<TransactionStatus>>,
    ) {
        if self
            .recover_progress
            .with_untracked(UsersActionProgress::is_pending)
        {
            return;
        }
        let submission = self
            .recover_draft
            .with_untracked(UsersRecoveryDraft::submission);
        let submission = match submission {
            Ok(submission) => submission,
            Err(error) => {
                self.recover_validation
                    .set(Some(error.current_context().to_string()));
                return;
            }
        };
        self.recover_validation.set(None);
        let reference = submission
            .explicit_reference
            .clone()
            .verified("UsersRecoveryDraft::submission parses a required execution reference");
        let attempt = advance_counter(self.recover_attempt);
        self.active_recover_attempt.set(Some(attempt));
        self.recover_progress.set(UsersActionProgress::Submitting {
            reference: reference.clone(),
        });
        let prompt_transaction =
            transaction_status.with_untracked(|status| ActiveTransaction::of(status.as_ref()));
        terminal_lines.update(|lines| {
            lines.push(TermLine::prompt(
                submission.presentation.clone(),
                prompt_transaction,
            ));
        });
        let (expected_transaction_position, domain) =
            write_transaction_scope(transaction_status.get_untracked());
        let context = UsersRecoverContext {
            attempt,
            presentation: submission.presentation.clone(),
            reference: reference.clone(),
        };
        let queued = ConsoleRequest::Command {
            request: CommandRequest {
                query: submission.query.clone(),
                domain,
                execution_reference: reference.clone(),
                expected_transaction_position,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::Recover(context)),
        };
        send_or_fail_mutation(
            request_tx,
            queued,
            reference,
            self.recover_progress,
            self.active_recover_attempt,
        );
    }

    fn dispatch_action_submission(
        self,
        submission: UsersActionSubmission,
        request_tx: RwSignal<Option<RequestSender>>,
        terminal_lines: RwSignal<TermLineHistory>,
        transaction_status: RwSignal<Option<TransactionStatus>>,
    ) {
        let reference = submission
            .explicit_reference
            .clone()
            .unwrap_or_else(command_execution_reference);
        let attempt = advance_counter(self.action_attempt);
        let is_self = self
            .current_user
            .with_untracked(|current| current.as_ref() == Some(&submission.target));
        self.active_action_attempt.set(Some(attempt));
        self.action_progress.set(UsersActionProgress::Submitting {
            reference: reference.clone(),
        });
        let prompt_transaction =
            transaction_status.with_untracked(|status| ActiveTransaction::of(status.as_ref()));
        terminal_lines.update(|lines| {
            lines.push(TermLine::prompt(
                submission.presentation.clone(),
                prompt_transaction,
            ));
        });
        let (expected_transaction_position, domain) =
            write_transaction_scope(transaction_status.get_untracked());
        let context = UsersActionContext {
            attempt,
            target: submission.target.clone(),
            kind: submission.kind,
            is_self,
            presentation: submission.presentation.clone(),
            reference: reference.clone(),
        };
        let queued = ConsoleRequest::Command {
            request: CommandRequest {
                query: submission.query.clone(),
                domain,
                execution_reference: reference.clone(),
                expected_transaction_position,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::Action(context)),
        };
        send_or_fail_mutation(
            request_tx,
            queued,
            reference,
            self.action_progress,
            self.active_action_attempt,
        );
    }

    fn prepare_current_user(self) -> ConsoleRequest {
        let sequence = advance_counter(self.current_user_seq);
        ConsoleRequest::Command {
            request: CommandRequest {
                query: show_current_user_statement(),
                domain: None,
                execution_reference: command_execution_reference(),
                expected_transaction_position: None,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::CurrentUser { sequence }),
        }
    }

    fn prepare_directory_page(self) -> ConsoleRequest {
        let sequence = advance_counter(self.directory_seq);
        let (page_index, after) = self
            .page_stack
            .with_untracked(|stack| (stack.current_index(), stack.current_after()));
        let query = self.page_size.get_untracked().show_users_statement(after);
        self.directory.set(DirectoryLoad::Loading);
        ConsoleRequest::Command {
            request: CommandRequest {
                query,
                domain: None,
                execution_reference: command_execution_reference(),
                expected_transaction_position: None,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::Directory {
                sequence,
                page_index,
            }),
        }
    }

    fn prepare_user_detail(self, target: UserName) -> Vec<ConsoleRequest> {
        let sequence = advance_counter(self.detail_seq);
        self.detail.set(UserDetailLoad::Loading(target.clone()));
        let describe = ConsoleRequest::Command {
            request: CommandRequest {
                query: describe_user_statement(&target),
                domain: None,
                execution_reference: command_execution_reference(),
                expected_transaction_position: None,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::Describe {
                sequence,
                target: target.clone(),
            }),
        };
        let show_create = ConsoleRequest::Command {
            request: CommandRequest {
                query: show_create_user_statement(&target),
                domain: None,
                execution_reference: command_execution_reference(),
                expected_transaction_position: None,
                expected_preview: None,
            },
            purpose: CommandPurpose::Users(UsersCommandPurpose::ShowCreate { sequence, target }),
        };
        vec![describe, show_create]
    }

    fn dispatch_reads(
        self,
        request_tx: RwSignal<Option<RequestSender>>,
        requests: Vec<ConsoleRequest>,
    ) {
        let Some(sender) = request_tx.get_untracked() else {
            self.report_read_send_refusal(&requests, SESSION_UNAVAILABLE);
            return;
        };
        for request in requests {
            let purpose_snapshot = match &request {
                ConsoleRequest::Command {
                    purpose: CommandPurpose::Users(purpose),
                    ..
                } => Some(purpose.clone()),
                _ => None,
            };
            if let Err(refusal) = sender.send(request)
                && let Some(purpose) = purpose_snapshot
            {
                let message = refusal.current_context().to_string();
                self.apply_read_failure(purpose, message);
            }
        }
    }

    fn report_read_send_refusal(self, requests: &[ConsoleRequest], reason: &str) {
        for request in requests {
            if let ConsoleRequest::Command {
                purpose: CommandPurpose::Users(purpose),
                ..
            } = request
            {
                self.apply_read_failure(purpose.clone(), reason.to_string());
            }
        }
    }

    fn apply_read_failure(self, purpose: UsersCommandPurpose, reason: String) {
        match purpose {
            UsersCommandPurpose::CurrentUser { sequence } => {
                if self.current_user_seq.get_untracked() == sequence {
                    self.current_user_error.set(Some(reason));
                }
            }
            UsersCommandPurpose::Directory { sequence, .. } => {
                if self.directory_seq.get_untracked() == sequence {
                    self.directory.set(DirectoryLoad::Refused(reason));
                }
            }
            UsersCommandPurpose::Describe { sequence, target }
            | UsersCommandPurpose::ShowCreate { sequence, target } => {
                if self.detail_seq.get_untracked() == sequence {
                    self.detail.set(UserDetailLoad::Ready {
                        name: target,
                        description: None,
                        create_declaration: None,
                        refusal: Some(reason),
                    });
                }
            }
            UsersCommandPurpose::Action(_) | UsersCommandPurpose::Recover(_) => {}
        }
    }

    pub(crate) fn mark_queued_reconnect(self, purpose: &UsersCommandPurpose) {
        match purpose {
            UsersCommandPurpose::Action(context) => {
                if self.active_action_attempt.get_untracked() == Some(context.attempt) {
                    self.action_progress
                        .set(UsersActionProgress::QueuedReconnect {
                            reference: context.reference.clone(),
                        });
                }
            }
            UsersCommandPurpose::Recover(context) => {
                if self.active_recover_attempt.get_untracked() == Some(context.attempt) {
                    self.recover_progress
                        .set(UsersActionProgress::QueuedReconnect {
                            reference: context.reference.clone(),
                        });
                }
            }
            UsersCommandPurpose::CurrentUser { .. }
            | UsersCommandPurpose::Directory { .. }
            | UsersCommandPurpose::Describe { .. }
            | UsersCommandPurpose::ShowCreate { .. } => {}
        }
    }

    pub(crate) fn mark_uncertain(self, purpose: &UsersCommandPurpose, detail: String) {
        match purpose {
            UsersCommandPurpose::Action(context) => {
                if self.active_action_attempt.get_untracked() == Some(context.attempt) {
                    self.action_progress.set(UsersActionProgress::Uncertain {
                        reference: context.reference.clone(),
                        detail,
                    });
                }
            }
            UsersCommandPurpose::Recover(context) => {
                if self.active_recover_attempt.get_untracked() == Some(context.attempt) {
                    self.recover_progress.set(UsersActionProgress::Uncertain {
                        reference: context.reference.clone(),
                        detail,
                    });
                }
            }
            UsersCommandPurpose::CurrentUser { .. }
            | UsersCommandPurpose::Directory { .. }
            | UsersCommandPurpose::Describe { .. }
            | UsersCommandPurpose::ShowCreate { .. } => {}
        }
    }

    pub(crate) fn fail_request(
        self,
        purpose: UsersCommandPurpose,
        reason: String,
        after_admission: bool,
        terminal_lines: RwSignal<TermLineHistory>,
    ) {
        if after_admission
            && matches!(
                purpose,
                UsersCommandPurpose::Action(_) | UsersCommandPurpose::Recover(_)
            )
        {
            terminal_lines.update(|lines| lines.push(TermLine::error(reason.clone())));
            self.mark_uncertain(&purpose, reason);
            match purpose {
                UsersCommandPurpose::Action(context)
                    if self.active_action_attempt.get_untracked() == Some(context.attempt) =>
                {
                    self.active_action_attempt.set(None);
                    self.action_draft.update(|slot| {
                        if let Some(draft) = slot.as_mut() {
                            draft.clear_secret();
                        }
                    });
                }
                UsersCommandPurpose::Recover(context)
                    if self.active_recover_attempt.get_untracked() == Some(context.attempt) =>
                {
                    self.active_recover_attempt.set(None);
                    self.recover_draft.update(UsersRecoveryDraft::clear_secret);
                }
                _ => {}
            }
            return;
        }
        match purpose {
            UsersCommandPurpose::CurrentUser { .. }
            | UsersCommandPurpose::Directory { .. }
            | UsersCommandPurpose::Describe { .. }
            | UsersCommandPurpose::ShowCreate { .. } => {
                self.apply_read_failure(purpose, reason);
            }
            UsersCommandPurpose::Action(context) => {
                terminal_lines.update(|lines| lines.push(TermLine::error(reason.clone())));
                if self.active_action_attempt.get_untracked() == Some(context.attempt) {
                    self.active_action_attempt.set(None);
                    self.action_progress.set(UsersActionProgress::Failed {
                        reference: context.reference,
                        message: reason,
                    });
                }
            }
            UsersCommandPurpose::Recover(context) => {
                terminal_lines.update(|lines| lines.push(TermLine::error(reason.clone())));
                if self.active_recover_attempt.get_untracked() == Some(context.attempt) {
                    self.active_recover_attempt.set(None);
                    self.recover_progress.set(UsersActionProgress::Failed {
                        reference: context.reference,
                        message: reason,
                    });
                }
            }
        }
    }

    /// Applies one Users panel command outcome and returns any follow-up read requests (such as
    /// selecting the initial user or refreshing after an edit or missing target).
    pub(crate) fn handle_outcome(
        self,
        purpose: UsersCommandPurpose,
        outcome: CommandOutcome,
        terminal_lines: RwSignal<TermLineHistory>,
    ) -> Vec<ConsoleRequest> {
        match purpose {
            UsersCommandPurpose::CurrentUser { sequence } => {
                self.apply_current_user(sequence, outcome)
            }
            UsersCommandPurpose::Directory {
                sequence,
                page_index,
            } => self.apply_directory(sequence, page_index, outcome),
            UsersCommandPurpose::Describe { sequence, target } => {
                self.apply_describe(sequence, target, outcome)
            }
            UsersCommandPurpose::ShowCreate { sequence, target } => {
                self.apply_show_create(sequence, target, outcome)
            }
            UsersCommandPurpose::Action(context) => {
                self.apply_action_outcome(context, outcome, terminal_lines)
            }
            UsersCommandPurpose::Recover(context) => {
                self.apply_recover_outcome(context, outcome, terminal_lines)
            }
        }
    }

    fn apply_current_user(self, sequence: u64, outcome: CommandOutcome) -> Vec<ConsoleRequest> {
        if self.current_user_seq.get_untracked() != sequence {
            return Vec::new();
        }
        match outcome.user_inspection.as_deref() {
            Some(UserInspection::CurrentUser(current)) => {
                let user = current.current_user.clone();
                self.current_user.set(Some(user.clone()));
                self.current_user_error.set(None);
                if self.open.get_untracked() && self.selected_user.get_untracked().is_none() {
                    self.selected_user.set(Some(user.clone()));
                    return self.prepare_user_detail(user);
                }
            }
            _ => {
                self.current_user_error.set(Some(non_empty_or(
                    outcome.message,
                    "The server answered SHOW CURRENT USER without a typed user identity",
                )));
            }
        }
        Vec::new()
    }

    fn apply_directory(
        self,
        sequence: u64,
        page_index: usize,
        outcome: CommandOutcome,
    ) -> Vec<ConsoleRequest> {
        if self.directory_seq.get_untracked() != sequence {
            return Vec::new();
        }
        match outcome.user_inspection.as_deref() {
            Some(UserInspection::Directory(page)) => {
                self.page_stack.update(|stack| {
                    stack.apply_loaded(page_index, page.next_after().cloned());
                });
                let entries = page.users().to_vec();
                self.directory.set(DirectoryLoad::Ready(page.clone()));
                if self.selected_user.get_untracked().is_none()
                    && let Some(initial) = choose_initial_selection(
                        &entries,
                        self.current_user.get_untracked().as_ref(),
                    )
                {
                    self.selected_user.set(Some(initial.clone()));
                    return self.prepare_user_detail(initial);
                }
            }
            Some(UserInspection::Refused(refused)) => {
                let detail = refused
                    .detail
                    .clone()
                    .unwrap_or_else(|| refused.reason.default_message().to_string());
                self.directory.set(DirectoryLoad::Refused(detail));
            }
            _ => {
                self.directory.set(DirectoryLoad::Refused(non_empty_or(
                    outcome.message,
                    "The server answered SHOW USERS without a typed directory page",
                )));
            }
        }
        Vec::new()
    }

    fn apply_describe(
        self,
        sequence: u64,
        target: UserName,
        outcome: CommandOutcome,
    ) -> Vec<ConsoleRequest> {
        if self.detail_seq.get_untracked() != sequence {
            return Vec::new();
        }
        match outcome.user_inspection.as_deref() {
            Some(UserInspection::Description(description)) => {
                let description = description.clone();
                self.detail.update(|load| {
                    let existing_create = match load {
                        UserDetailLoad::Ready {
                            name,
                            create_declaration,
                            ..
                        } if name == &target => create_declaration.clone(),
                        _ => None,
                    };
                    *load = UserDetailLoad::Ready {
                        name: target.clone(),
                        description: Some(description),
                        create_declaration: existing_create,
                        refusal: None,
                    };
                });
            }
            Some(UserInspection::Refused(refused))
                if refused.reason == UserInspectionRefusal::UserNotFound =>
            {
                let message = refused
                    .detail
                    .clone()
                    .unwrap_or_else(|| format!("user '{}' does not exist", target.as_str()));
                self.detail.set(UserDetailLoad::Missing {
                    name: target,
                    message,
                });
                return vec![self.prepare_directory_page()];
            }
            Some(UserInspection::Refused(refused)) => {
                let detail = refused
                    .detail
                    .clone()
                    .unwrap_or_else(|| refused.reason.default_message().to_string());
                self.merge_detail_refusal(target, detail);
            }
            _ => {
                self.merge_detail_refusal(
                    target,
                    non_empty_or(outcome.message, "Could not inspect user details"),
                );
            }
        }
        Vec::new()
    }

    fn apply_show_create(
        self,
        sequence: u64,
        target: UserName,
        outcome: CommandOutcome,
    ) -> Vec<ConsoleRequest> {
        if self.detail_seq.get_untracked() != sequence {
            return Vec::new();
        }
        match outcome.user_inspection.as_deref() {
            Some(UserInspection::CreateDeclaration(declaration)) => {
                let declaration = declaration.clone();
                self.detail.update(|load| {
                    let existing_description = match load {
                        UserDetailLoad::Ready {
                            name, description, ..
                        } if name == &target => description.clone(),
                        _ => None,
                    };
                    *load = UserDetailLoad::Ready {
                        name: target.clone(),
                        description: existing_description,
                        create_declaration: Some(declaration),
                        refusal: None,
                    };
                });
            }
            Some(UserInspection::Refused(refused))
                if refused.reason == UserInspectionRefusal::UserNotFound =>
            {
                let message = refused
                    .detail
                    .clone()
                    .unwrap_or_else(|| format!("user '{}' does not exist", target.as_str()));
                self.detail.set(UserDetailLoad::Missing {
                    name: target,
                    message,
                });
                return vec![self.prepare_directory_page()];
            }
            Some(UserInspection::Refused(refused)) => {
                let detail = refused
                    .detail
                    .clone()
                    .unwrap_or_else(|| refused.reason.default_message().to_string());
                self.merge_detail_refusal(target, detail);
            }
            _ => {
                self.merge_detail_refusal(
                    target,
                    non_empty_or(outcome.message, "Could not load redacted creation template"),
                );
            }
        }
        Vec::new()
    }

    fn merge_detail_refusal(self, target: UserName, refusal: String) {
        self.detail.update(|load| match load {
            UserDetailLoad::Ready {
                name,
                refusal: existing,
                ..
            } if name == &target => {
                *existing = Some(refusal);
            }
            _ => {
                *load = UserDetailLoad::Ready {
                    name: target,
                    description: None,
                    create_declaration: None,
                    refusal: Some(refusal),
                };
            }
        });
    }

    fn apply_action_outcome(
        self,
        context: UsersActionContext,
        outcome: CommandOutcome,
        terminal_lines: RwSignal<TermLineHistory>,
    ) -> Vec<ConsoleRequest> {
        let disposition = outcome.disposition.clone();
        let message = outcome.message.clone();
        let reference = outcome.execution_reference.clone();
        let lines = command_outcome_lines(outcome, &context.presentation);
        terminal_lines.update(|terminal| terminal.extend(lines));

        if self.active_action_attempt.get_untracked() != Some(context.attempt) {
            return Vec::new();
        }
        self.active_action_attempt.set(None);
        match disposition {
            CommandDisposition::Completed { .. } => {
                self.clear_action_draft();
                self.action_progress.set(UsersActionProgress::Completed {
                    reference,
                    message: non_empty_or(message, "Completed"),
                    unchanged: false,
                });
                if context.is_self && context.kind == UsersActionKind::ChangePassword {
                    self.last_self_password_change
                        .set(Some(context.target.clone()));
                    return Vec::new();
                }
                if context.kind == UsersActionKind::Delete
                    && self.selected_user.get_untracked().as_ref() == Some(&context.target)
                {
                    self.selected_user.set(None);
                    self.detail.set(UserDetailLoad::Empty);
                }
                self.prepare_refresh_all()
            }
            CommandDisposition::Unchanged => {
                self.clear_action_draft();
                self.action_progress.set(UsersActionProgress::Completed {
                    reference,
                    message: non_empty_or(message, "Unchanged"),
                    unchanged: true,
                });
                self.prepare_refresh_all()
            }
            CommandDisposition::UserNotFound(missing) => {
                self.clear_action_draft();
                let fallback = format!("user '{}' does not exist", missing.as_str());
                let text = non_empty_or(message, &fallback);
                self.action_progress.set(UsersActionProgress::Failed {
                    reference,
                    message: text.clone(),
                });
                if self.selected_user.get_untracked().as_ref() == Some(&missing) {
                    self.detail.set(UserDetailLoad::Missing {
                        name: missing,
                        message: text,
                    });
                }
                vec![self.prepare_directory_page()]
            }
            CommandDisposition::PasswordProfileRefused(_) => {
                self.action_draft.update(|slot| {
                    if let Some(draft) = slot.as_mut() {
                        draft.clear_secret();
                    }
                });
                self.action_progress.set(UsersActionProgress::Failed {
                    reference,
                    message: non_empty_or(message, "Password does not meet the password profile"),
                });
                Vec::new()
            }
            CommandDisposition::UserAccessSelfTarget(_)
            | CommandDisposition::LastEnabledUser
            | CommandDisposition::Failed
            | CommandDisposition::ExecutionReferenceConflict(_)
            | CommandDisposition::ExecutionReferenceExpired
            | CommandDisposition::TransactionDetached { .. }
            | CommandDisposition::TransactionTakenOver { .. }
            | CommandDisposition::PreviewStale { .. }
            | CommandDisposition::NotLeader(_)
            | CommandDisposition::OutcomeUnknown(_) => {
                self.action_draft.update(|slot| {
                    if let Some(draft) = slot.as_mut() {
                        draft.clear_secret();
                    }
                });
                self.action_progress.set(UsersActionProgress::Failed {
                    reference,
                    message: non_empty_or(message, "User command failed"),
                });
                self.prepare_refresh_all()
            }
        }
    }

    fn apply_recover_outcome(
        self,
        context: UsersRecoverContext,
        outcome: CommandOutcome,
        terminal_lines: RwSignal<TermLineHistory>,
    ) -> Vec<ConsoleRequest> {
        let disposition = outcome.disposition.clone();
        let message = outcome.message.clone();
        let reference = outcome.execution_reference.clone();
        let lines = command_outcome_lines(outcome, &context.presentation);
        terminal_lines.update(|terminal| terminal.extend(lines));

        if self.active_recover_attempt.get_untracked() != Some(context.attempt) {
            return Vec::new();
        }
        self.active_recover_attempt.set(None);
        self.recover_draft.update(UsersRecoveryDraft::clear_secret);
        match disposition {
            CommandDisposition::Completed { .. } => {
                self.recover_progress.set(UsersActionProgress::Completed {
                    reference,
                    message: non_empty_or(message, "Recovered completed outcome"),
                    unchanged: false,
                });
                self.prepare_refresh_all()
            }
            CommandDisposition::Unchanged => {
                self.recover_progress.set(UsersActionProgress::Completed {
                    reference,
                    message: non_empty_or(message, "Recovered unchanged outcome"),
                    unchanged: true,
                });
                self.prepare_refresh_all()
            }
            _ => {
                self.recover_progress.set(UsersActionProgress::Failed {
                    reference,
                    message: non_empty_or(message, "Recovery refused"),
                });
                Vec::new()
            }
        }
    }
}

fn choose_initial_selection(
    entries: &[nervix_models::UserDirectoryEntry],
    current_user: Option<&UserName>,
) -> Option<UserName> {
    // Bounded by one keyset page of at most session_collection_entries users.
    if let Some(current) = current_user
        && entries.iter().any(|entry| &entry.name == current)
    {
        return Some(current.clone());
    }
    entries.first().map(|entry| entry.name.clone())
}

fn write_transaction_scope(
    transaction: Option<TransactionStatus>,
) -> (
    Option<TransactionPosition>,
    Option<nervix_models::DomainName>,
) {
    match transaction {
        Some(status) if status.lifecycle().is_active() => (
            Some(status.accepted_operations()),
            Some(status.domain().clone()),
        ),
        Some(_) | None => (None, None),
    }
}

fn send_or_fail_mutation(
    request_tx: RwSignal<Option<RequestSender>>,
    request: ConsoleRequest,
    reference: CommandExecutionReference,
    progress: RwSignal<UsersActionProgress>,
    active_attempt: RwSignal<Option<u64>>,
) {
    let Some(sender) = request_tx.get_untracked() else {
        active_attempt.set(None);
        progress.set(UsersActionProgress::Failed {
            reference,
            message: SESSION_UNAVAILABLE.to_string(),
        });
        return;
    };
    if let Err(refusal) = sender.send(request) {
        active_attempt.set(None);
        progress.set(UsersActionProgress::Failed {
            reference,
            message: refusal.current_context().to_string(),
        });
    }
}

fn advance_counter(signal: RwSignal<u64>) -> u64 {
    let next = signal
        .get_untracked()
        .checked_add(1)
        .assured("a browser console cannot issue 2^64 user requests");
    signal.set(next);
    next
}

fn non_empty_or(message: String, fallback: &str) -> String {
    if message.is_empty() {
        fallback.to_string()
    } else {
        message
    }
}

#[cfg(target_arch = "wasm32")]
fn restore_focus(element_id: &str) {
    if let Some(document) = web_sys::window().and_then(|window| window.document())
        && let Some(element) = document.get_element_by_id(element_id)
        && let Ok(element) = element.dyn_into::<web_sys::HtmlElement>()
    {
        element
            .focus()
            .discarded("the Users panel trigger remains focusable while its panel closes");
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn restore_focus(_element_id: &str) {}
