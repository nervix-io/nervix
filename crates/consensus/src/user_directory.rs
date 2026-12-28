//! Read-only committed cluster user directory projections.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Keyset-paged directory reads, single-user descriptions, redacted creation
//!   declarations and prefix completion lookups directly over the applied state publication,
//!   without ever cloning or exposing password credentials.
//! - **Depends on.** The applied consensus state publication, entity-label policy capture and
//!   vocabulary user-inspection types.
//! - **Must not know.** Password hashing, sessions, wire framing or Plexus parsing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns read-only committed cluster user directory projections"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_models::{
    EntityLabelPolicy, UserAccessStatus, UserCreateDeclaration, UserDescription,
    UserDirectoryEntry, UserDirectoryPage, UserName,
};
use nervix_primitives::sync::blocking::RwLock;
use thiserror::Error;

use crate::{Observer, StateMachineData};

/// Why a read-only user directory projection could not be captured.
#[derive(Debug, Error)]
pub enum UserDirectoryReadError {
    #[error("cluster parameter policy is not yet committed on this node")]
    PolicyUnavailable,
    #[error("user '{name}' does not exist")]
    UserNotFound { name: UserName },
    #[error("applied user directory violates its ordering invariant")]
    InvalidDirectory,
    #[error("stored user labels violate their committed label policy")]
    InvalidLabels,
}

fn revision(state: &StateMachineData) -> u64 {
    match &state.last_applied_log_id {
        Some(log_id) => log_id.index,
        None => 0,
    }
}

fn label_policy(
    state: &StateMachineData,
) -> Result<EntityLabelPolicy, Report<UserDirectoryReadError>> {
    let Some(parameters) = state.parameters.as_ref() else {
        return Err(Report::new(UserDirectoryReadError::PolicyUnavailable));
    };
    Ok(EntityLabelPolicy::from(parameters))
}

/// Captures one keyset-paged slice of the committed user directory strictly after `after` at one
/// applied revision, visiting at most `max_entries + 1` records without cloning any password
/// credential or label map.
pub(crate) fn capture_user_directory_page(
    applied: &RwLock<StateMachineData>,
    after: Option<&UserName>,
    max_entries: usize,
) -> Result<UserDirectoryPage, Report<UserDirectoryReadError>> {
    let state = applied.read();
    inspect_user_directory_page(&state, after, max_entries)
}

fn inspect_user_directory_page(
    state: &StateMachineData,
    after: Option<&UserName>,
    max_entries: usize,
) -> Result<UserDirectoryPage, Report<UserDirectoryReadError>> {
    let mut users = Vec::with_capacity(max_entries.min(state.users.len()));
    let mut has_more = false;
    match after {
        Some(cursor) => {
            for (name, _record) in state.users.range_after(cursor) {
                if users.len() == max_entries {
                    has_more = true;
                    break;
                }
                users.push(UserDirectoryEntry {
                    name: name.clone(),
                    status: UserAccessStatus::Enabled,
                });
            }
        }
        None => {
            for (name, _record) in state.users.iter() {
                if users.len() == max_entries {
                    has_more = true;
                    break;
                }
                users.push(UserDirectoryEntry {
                    name: name.clone(),
                    status: UserAccessStatus::Enabled,
                });
            }
        }
    }
    let next_after = if has_more {
        users.last().map(|entry| entry.name.clone())
    } else {
        None
    };
    UserDirectoryPage::new(revision(state), users, next_after)
        .change_context(UserDirectoryReadError::InvalidDirectory)
}

/// Captures one committed user's description (canonical name, effective access status, applied
/// revision, complete labels and committed label policy) from a single state publication without
/// reading or cloning its password credential.
pub(crate) fn capture_user_description(
    applied: &RwLock<StateMachineData>,
    name: &UserName,
) -> Result<UserDescription, Report<UserDirectoryReadError>> {
    let state = applied.read();
    inspect_user_description(&state, name)
}

fn inspect_user_description(
    state: &StateMachineData,
    name: &UserName,
) -> Result<UserDescription, Report<UserDirectoryReadError>> {
    let policy = label_policy(state)?;
    let committed = state
        .users
        .get(name)
        .ok_or_else(|| Report::new(UserDirectoryReadError::UserNotFound { name: name.clone() }))?;
    let record = &committed.record;
    UserDescription::new(
        record.name.clone(),
        UserAccessStatus::Enabled,
        revision(state),
        record.labels.clone(),
        policy,
    )
    .change_context(UserDirectoryReadError::InvalidLabels)
}

/// Captures one committed user's redacted public `CREATE USER` declaration with exact labels and
/// separate access status from a single state publication without touching its password credential.
pub(crate) fn capture_user_create_declaration(
    applied: &RwLock<StateMachineData>,
    name: &UserName,
) -> Result<UserCreateDeclaration, Report<UserDirectoryReadError>> {
    let state = applied.read();
    inspect_user_create_declaration(&state, name)
}

fn inspect_user_create_declaration(
    state: &StateMachineData,
    name: &UserName,
) -> Result<UserCreateDeclaration, Report<UserDirectoryReadError>> {
    let policy = label_policy(state)?;
    let committed = state
        .users
        .get(name)
        .ok_or_else(|| Report::new(UserDirectoryReadError::UserNotFound { name: name.clone() }))?;
    let record = &committed.record;
    UserCreateDeclaration::new(
        record.name.clone(),
        UserAccessStatus::Enabled,
        revision(state),
        record.labels.clone(),
        policy,
    )
    .change_context(UserDirectoryReadError::InvalidLabels)
}

/// Captures committed canonical user names matching `prefix` for completion without cloning
/// password credentials or labels.
pub(crate) fn capture_user_names_with_prefix(
    applied: &RwLock<StateMachineData>,
    prefix: &str,
) -> Vec<UserName> {
    let state = applied.read();
    state
        .users
        .keys()
        .filter(|name| name.as_str().starts_with(prefix))
        .cloned()
        .collect()
}

impl Observer {
    /// Captures one bounded page of the committed cluster user directory at one applied revision.
    pub fn user_directory_page(
        &self,
        after: Option<&UserName>,
        max_entries: usize,
    ) -> Result<UserDirectoryPage, Report<UserDirectoryReadError>> {
        capture_user_directory_page(&self.inner.store.inner.state_machine, after, max_entries)
    }

    /// Captures one committed user's description and complete labels under the committed label
    /// policy at one applied revision.
    pub fn user_description(
        &self,
        name: &UserName,
    ) -> Result<UserDescription, Report<UserDirectoryReadError>> {
        capture_user_description(&self.inner.store.inner.state_machine, name)
    }

    /// Captures one committed user's redacted `CREATE USER` declaration with exact labels and
    /// separate access status at one applied revision.
    pub fn user_create_declaration(
        &self,
        name: &UserName,
    ) -> Result<UserCreateDeclaration, Report<UserDirectoryReadError>> {
        capture_user_create_declaration(&self.inner.store.inner.state_machine, name)
    }

    /// Lists committed canonical user names matching `prefix` for grammar-derived completion.
    pub fn user_names_with_prefix(&self, prefix: &str) -> Vec<UserName> {
        capture_user_names_with_prefix(&self.inner.store.inner.state_machine, prefix)
    }
}

#[cfg(test)]
mod tests;
