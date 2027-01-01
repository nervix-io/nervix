//! Owned drafts, pagination state, and impact descriptions for the web console Users panel.
//!
//! Layer: edges.
//! - **Owns.** The Users panel's bounded page-size and keyset pagination state, the lifecycle
//!   action and recovery drafts that build canonical Plexus commands with masked previews, and the
//!   secret zeroization contract for transient password inputs.
//! - **Depends on.** Cluster user Models, canonical Plexus rendering, client statement parsing,
//!   and `zeroize`.
//! - **Must not know.** WebSockets, Leptos signals, DOM elements, password hashing, or consensus
//!   storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "owns pure Users panel drafts, pagination state, and masked Plexus rendering"
    )
)]

use std::{fmt, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    AdministrativeLabelTarget, CommandExecutionReference, DeleteUser, DescribeUser,
    EntityLabelTarget, InspectionFormat, SetUserAccess, SetUserPassword, ShowCreateUser,
    ShowCurrentUser, ShowUsers, Statement, UserAccessStatus, UserDirectoryPageRequest, UserName,
};
use nervix_plexus::client_statement::{ClientStatement, parse_client_statement};
use thiserror::Error;

/// Default number of directory entries requested per page in the Users panel.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "default bounded page size shown in the Users panel directory"
    )
)]
pub(crate) const DEFAULT_PAGE_SIZE: u64 = 25;

/// Fixed page size options offered in the Users panel directory selector.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fixed page-size presets for keyset paging in the Users panel"
    )
)]
pub(crate) const PAGE_SIZE_OPTIONS: &[u64] = &[2, 5, 10, 25, 50];

/// Masked password placeholder shown in previews and echoed in the console transcript.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fixed eight-asterisk mask matching Create User preview and terminal redaction"
    )
)]
pub(crate) const MASKED_PASSWORD_PREVIEW: &str = "********";

/// Typed validation failure when building a Users panel command or recovery submission.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum UsersDraftError {
    #[error("user name must be a valid canonical login name")]
    InvalidUserName,
    #[error("password is required")]
    PasswordRequired,
    #[error("execution reference must be a valid command execution reference")]
    InvalidExecutionReference,
    #[error("page size must be a positive whole number")]
    InvalidPageSize,
    #[error("failed to render canonical Plexus statement")]
    CanonicalPlexus,
}

/// Bounded positive page size for `SHOW USERS LIMIT <n> [AFTER <name>]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UsersPageSize(NonZeroU64);

impl Default for UsersPageSize {
    fn default() -> Self {
        Self(NonZeroU64::new(DEFAULT_PAGE_SIZE).assured("DEFAULT_PAGE_SIZE is a nonzero constant"))
    }
}

impl UsersPageSize {
    pub(crate) fn parse(raw: &str) -> error_stack::Result<Self, UsersDraftError> {
        let parsed = raw
            .trim()
            .parse::<u64>()
            .map_err(|_| Report::new(UsersDraftError::InvalidPageSize))?;
        let nonzero =
            NonZeroU64::new(parsed).ok_or_else(|| Report::new(UsersDraftError::InvalidPageSize))?;
        Ok(Self(nonzero))
    }

    pub(crate) const fn get(self) -> u64 {
        self.0.get()
    }

    pub(crate) fn show_users_statement(self, after: Option<UserName>) -> String {
        ShowUsers {
            page: Some(UserDirectoryPageRequest {
                limit: self.0,
                after,
            }),
            format: InspectionFormat::Text,
        }
        .to_canonical_plexus()
    }
}

/// Canonical `SHOW CURRENT USER` read statement used by the Users panel.
pub(crate) fn show_current_user_statement() -> String {
    ShowCurrentUser {
        format: InspectionFormat::Text,
    }
    .to_canonical_plexus()
}

/// Canonical `DESCRIBE USER <name>` read statement used by the Users panel.
pub(crate) fn describe_user_statement(name: &UserName) -> String {
    DescribeUser {
        name: name.clone(),
        format: InspectionFormat::Text,
    }
    .to_canonical_plexus()
}

/// Canonical `SHOW CREATE USER <name>` read statement used by the Users panel.
pub(crate) fn show_create_user_statement(name: &UserName) -> String {
    ShowCreateUser {
        name: name.clone(),
        format: InspectionFormat::Text,
    }
    .to_canonical_plexus()
}

/// Keyset pagination cursor stack for `SHOW USERS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UsersPageStack {
    /// Entry `i` holds the `AFTER` cursor for 0-based page `i`. Entry 0 is always `None`.
    cursors: Vec<Option<UserName>>,
    current: usize,
    next_after: Option<UserName>,
}

impl Default for UsersPageStack {
    fn default() -> Self {
        Self {
            cursors: vec![None],
            current: 0,
            next_after: None,
        }
    }
}

impl UsersPageStack {
    pub(crate) fn current_index(&self) -> usize {
        self.current
    }

    pub(crate) fn page_number(&self) -> usize {
        self.current
            .checked_add(1)
            .assured("a browser pagination stack holds fewer than usize::MAX pages")
    }

    pub(crate) fn current_after(&self) -> Option<UserName> {
        self.cursors.get(self.current).cloned().flatten()
    }

    pub(crate) fn can_prev(&self) -> bool {
        self.current > 0
    }

    pub(crate) fn can_next(&self) -> bool {
        self.next_after.is_some()
    }

    /// Records the server's `next_after` cursor after a directory page loads.
    pub(crate) fn apply_loaded(&mut self, page_index: usize, next_after: Option<UserName>) {
        if page_index == self.current {
            self.next_after = next_after;
        }
    }

    /// Advances to the next keyset page when the current page reported `next_after`.
    pub(crate) fn step_next(&mut self) -> Option<(usize, Option<UserName>)> {
        let cursor = self.next_after.clone()?;
        let next_index = self
            .current
            .checked_add(1)
            .assured("a browser pagination stack holds fewer than usize::MAX pages");
        if next_index < self.cursors.len() {
            self.cursors[next_index] = Some(cursor.clone());
            self.cursors.truncate(
                next_index
                    .checked_add(1)
                    .assured("next_index + 1 fits usize"),
            );
        } else {
            self.cursors.push(Some(cursor.clone()));
        }
        self.current = next_index;
        self.next_after = None;
        Some((self.current, Some(cursor)))
    }

    /// Moves back one page in the cursor history.
    pub(crate) fn step_prev(&mut self) -> Option<(usize, Option<UserName>)> {
        let previous = self.current.checked_sub(1)?;
        self.current = previous;
        self.next_after = None;
        Some((self.current, self.current_after()))
    }

    /// Returns to page 1 without discarding the configured page size.
    pub(crate) fn reset_to_first(&mut self) {
        self.cursors.clear();
        self.cursors.push(None);
        self.current = 0;
        self.next_after = None;
    }
}

/// Lifecycle mutations offered by the Users panel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UsersActionKind {
    ChangePassword,
    Disable,
    Enable,
    Delete,
}

impl UsersActionKind {
    pub(crate) const fn confirm_label(self) -> &'static str {
        match self {
            Self::ChangePassword => "Confirm password change",
            Self::Disable => "Confirm disable",
            Self::Enable => "Confirm enable",
            Self::Delete => "Confirm permanent deletion",
        }
    }

    pub(crate) const fn value_key(self) -> &'static str {
        match self {
            Self::ChangePassword => "password",
            Self::Disable => "disable",
            Self::Enable => "enable",
            Self::Delete => "delete",
        }
    }

    pub(crate) fn from_value_key(raw: &str) -> Option<Self> {
        match raw {
            "password" => Some(Self::ChangePassword),
            "disable" => Some(Self::Disable),
            "enable" => Some(Self::Enable),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }
}

/// Plain-language impact statement displayed before confirming an account action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UsersActionImpact {
    pub(crate) target: UserName,
    pub(crate) is_self: bool,
    pub(crate) heading: &'static str,
    pub(crate) session_impact: String,
    pub(crate) permanence_note: Option<&'static str>,
}

/// Transient in-memory draft for a single Users panel lifecycle action.
///
/// The password buffer is never persisted and is zeroized on dismissal, completion, sign-out,
/// and `Drop`.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct UsersActionDraft {
    pub(crate) target: UserName,
    pub(crate) kind: UsersActionKind,
    pub(crate) password: String,
}

impl fmt::Debug for UsersActionDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UsersActionDraft")
            .field("target", &self.target)
            .field("kind", &self.kind)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl Drop for UsersActionDraft {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }
}

/// Built canonical Plexus submission for a Users panel action or outcome recovery.
///
/// `query` is zeroized on `Drop` when it carries a password; `presentation` always masks any
/// password with eight asterisks.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct UsersActionSubmission {
    pub(crate) target: UserName,
    pub(crate) kind: UsersActionKind,
    pub(crate) query: String,
    pub(crate) presentation: String,
    pub(crate) explicit_reference: Option<CommandExecutionReference>,
}

impl fmt::Debug for UsersActionSubmission {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UsersActionSubmission")
            .field("target", &self.target)
            .field("kind", &self.kind)
            .field("presentation", &self.presentation)
            .field("explicit_reference", &self.explicit_reference)
            .finish()
    }
}

impl Drop for UsersActionSubmission {
    fn drop(&mut self) {
        if self.kind == UsersActionKind::ChangePassword {
            zeroize::Zeroize::zeroize(&mut self.query);
        }
    }
}

impl UsersActionDraft {
    pub(crate) fn new(target: UserName, kind: UsersActionKind) -> Self {
        Self {
            target,
            kind,
            password: String::new(),
        }
    }

    pub(crate) fn clear_secret(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }

    /// Masked canonical Plexus preview shown before confirmation. Never exposes the password.
    pub(crate) fn masked_preview(&self) -> error_stack::Result<String, UsersDraftError> {
        masked_action_plexus(&self.target, self.kind)
    }

    /// Describes the exact target, session cutoff impact, and suspension vs deletion permanence.
    pub(crate) fn impact(&self, current_user: Option<&UserName>) -> UsersActionImpact {
        let is_self = current_user == Some(&self.target);
        let name = self.target.as_str();
        match self.kind {
            UsersActionKind::ChangePassword if is_self => UsersActionImpact {
                target: self.target.clone(),
                is_self: true,
                heading: "Change your own password",
                session_impact: format!(
                    "This will end all open sessions for '{name}', including this console, as \
                     servers apply the change. You will need to sign in again with the new \
                     password."
                ),
                permanence_note: Some(
                    "Your account identity, access status, and labels stay unchanged.",
                ),
            },
            UsersActionKind::ChangePassword => UsersActionImpact {
                target: self.target.clone(),
                is_self: false,
                heading: "Change account password",
                session_impact: format!(
                    "This will end all open sessions for '{name}' as servers apply the change. \
                     Other accounts stay connected."
                ),
                permanence_note: Some(
                    "Changing a password keeps the account's labels and current access status; it \
                     never enables a disabled account.",
                ),
            },
            UsersActionKind::Disable => UsersActionImpact {
                target: self.target.clone(),
                is_self,
                heading: "Suspend account access (temporary)",
                session_impact: format!(
                    "This will end all open sessions for '{name}' as servers apply the change. \
                     Re-enabling later will not revive ended sessions."
                ),
                permanence_note: Some(
                    "Suspension is temporary: the account keeps its password, identity, and \
                     labels so you can re-enable it later. Unlike permanent deletion, no data is \
                     removed.",
                ),
            },
            UsersActionKind::Enable => UsersActionImpact {
                target: self.target.clone(),
                is_self,
                heading: "Re-enable account access",
                session_impact: format!(
                    "'{name}' will be able to sign in again with its current password. Earlier \
                     ended sessions remain closed."
                ),
                permanence_note: Some("Existing labels and account identity remain intact."),
            },
            UsersActionKind::Delete => UsersActionImpact {
                target: self.target.clone(),
                is_self,
                heading: "Delete account permanently",
                session_impact: format!(
                    "This will end all open sessions for '{name}' as servers apply the change."
                ),
                permanence_note: Some(
                    "Deletion is permanent and removes the account, password, and labels. \
                     Creating a new user with the same name later creates a separate identity \
                     that cannot recover past work. Use Disable instead if you only want \
                     temporary suspension.",
                ),
            },
        }
    }

    /// Builds the canonical Plexus command and masked presentation for this draft.
    pub(crate) fn submission(&self) -> error_stack::Result<UsersActionSubmission, UsersDraftError> {
        build_action_submission(self.target.clone(), self.kind, &self.password, None)
    }
}

/// Transient form for explicitly recovering an uncertain Users panel mutation under its original
/// `CommandExecutionReference` after reconnect or fresh sign-in.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct UsersRecoveryDraft {
    pub(crate) execution_reference: String,
    pub(crate) target: String,
    pub(crate) kind: UsersActionKind,
    pub(crate) password: String,
}

impl Default for UsersRecoveryDraft {
    fn default() -> Self {
        Self {
            execution_reference: String::new(),
            target: String::new(),
            kind: UsersActionKind::ChangePassword,
            password: String::new(),
        }
    }
}

impl fmt::Debug for UsersRecoveryDraft {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UsersRecoveryDraft")
            .field("execution_reference", &self.execution_reference)
            .field("target", &self.target)
            .field("kind", &self.kind)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl Drop for UsersRecoveryDraft {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }
}

impl UsersRecoveryDraft {
    pub(crate) fn clear_secret(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }

    pub(crate) fn clear_all(&mut self) {
        self.clear_secret();
        self.execution_reference.clear();
        self.target.clear();
        self.kind = UsersActionKind::ChangePassword;
    }

    pub(crate) fn submission(&self) -> error_stack::Result<UsersActionSubmission, UsersDraftError> {
        let reference =
            CommandExecutionReference::parse(self.execution_reference.trim().to_string())
                .map_err(|_| Report::new(UsersDraftError::InvalidExecutionReference))?;
        let target = UserName::parse(self.target.trim())
            .map_err(|_| Report::new(UsersDraftError::InvalidUserName))?;
        build_action_submission(target, self.kind, &self.password, Some(reference))
    }
}

fn masked_action_plexus(
    target: &UserName,
    kind: UsersActionKind,
) -> error_stack::Result<String, UsersDraftError> {
    let statement = match kind {
        UsersActionKind::ChangePassword => Statement::SetUserPassword(SetUserPassword {
            name: target.clone(),
            password: MASKED_PASSWORD_PREVIEW.to_string(),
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
    statement
        .to_canonical_plexus()
        .change_context(UsersDraftError::CanonicalPlexus)
}

fn build_action_submission(
    target: UserName,
    kind: UsersActionKind,
    password: &str,
    explicit_reference: Option<CommandExecutionReference>,
) -> error_stack::Result<UsersActionSubmission, UsersDraftError> {
    let statement = match kind {
        UsersActionKind::ChangePassword => {
            if password.is_empty() {
                return Err(Report::new(UsersDraftError::PasswordRequired));
            }
            Statement::SetUserPassword(SetUserPassword {
                name: target.clone(),
                password: password.to_string(),
            })
        }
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
    let presentation = masked_action_plexus(&target, kind)?;
    let query = statement
        .to_canonical_plexus()
        .change_context(UsersDraftError::CanonicalPlexus)?;
    Ok(UsersActionSubmission {
        target,
        kind,
        query,
        presentation,
        explicit_reference,
    })
}

/// Whether a completed REPL command mutated cluster users, so an open Users panel refreshes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReplUserEffect {
    None,
    Mutated {
        /// Set when the command changed the password of a specific user.
        password_changed: Option<UserName>,
    },
}

pub(crate) fn classify_repl_user_mutation(query: &str) -> ReplUserEffect {
    let Ok(ClientStatement::Server(statement)) = parse_client_statement(query) else {
        return ReplUserEffect::None;
    };
    match statement {
        Statement::CreateUser(_) | Statement::SetUserAccess(_) | Statement::DeleteUser(_) => {
            ReplUserEffect::Mutated {
                password_changed: None,
            }
        }
        Statement::SetUserPassword(change) => ReplUserEffect::Mutated {
            password_changed: Some(change.name.clone()),
        },
        Statement::MutateEntityLabels(edit)
            if matches!(
                edit.entity,
                EntityLabelTarget::Administrative(AdministrativeLabelTarget::User(_))
            ) =>
        {
            ReplUserEffect::Mutated {
                password_changed: None,
            }
        }
        _ => ReplUserEffect::None,
    }
}
