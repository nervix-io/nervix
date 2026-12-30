//! Cluster user directory statements and typed read-only inspection projections.
//!
//! Layer: vocabulary.
//! - **Owns.** `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER` and `SHOW CREATE USER` statement
//!   Models, the typed `UserInspection` result and its canonical text and JSON projections.
//! - **Depends on.** Validated user names, exact entity labels and label policies, inspection
//!   formats and canonical Plexus string rendering.
//! - **Must not know.** Password credentials, consensus storage, sessions, parsing or wire framing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        vocabulary,
        reason = "owns cluster user inspection statements and typed read projections"
    )
)]

use std::{fmt, num::NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize, ser::SerializeStruct as _};
use thiserror::Error;

use crate::{EntityLabelError, EntityLabelPolicy, EntityLabels, InspectionFormat, UserName};

/// The visible password placeholder emitted by `SHOW CREATE USER`.
///
/// Unquoted `<redacted>` is rejected by the Plexus parser as a password string literal, so a
/// copied declaration must be given a new password before it can execute.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fixed non-executable password redaction marker for SHOW CREATE USER"
    )
)]
pub const REDACTED_USER_PASSWORD_MARKER: &str = "<redacted>";

/// Bounded keyset page request for `SHOW USERS`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct UserDirectoryPageRequest {
    pub limit: NonZeroU64,
    pub after: Option<UserName>,
}

/// `SHOW USERS [LIMIT <n> [AFTER <name>]] [FORMAT TEXT | JSON]`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ShowUsers {
    pub page: Option<UserDirectoryPageRequest>,
    pub format: InspectionFormat,
}

impl ShowUsers {
    pub fn to_canonical_plexus(&self) -> String {
        let mut text = "SHOW USERS".to_string();
        if let Some(page) = &self.page {
            text.push_str(&format!(" LIMIT {}", page.limit.get()));
            if let Some(after) = &page.after {
                text.push_str(&format!(" AFTER {}", after.as_str()));
            }
        }
        text.push_str(" FORMAT ");
        text.push_str(self.format.as_ref());
        text.push(';');
        text
    }
}

/// `SHOW CURRENT USER [FORMAT TEXT | JSON]`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ShowCurrentUser {
    pub format: InspectionFormat,
}

impl ShowCurrentUser {
    pub fn to_canonical_plexus(&self) -> String {
        format!("SHOW CURRENT USER FORMAT {};", self.format.as_ref())
    }
}

/// `DESCRIBE USER <name> [FORMAT TEXT | JSON]`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DescribeUser {
    pub name: UserName,
    pub format: InspectionFormat,
}

impl DescribeUser {
    pub fn to_canonical_plexus(&self) -> String {
        format!(
            "DESCRIBE USER {} FORMAT {};",
            self.name.as_str(),
            self.format.as_ref()
        )
    }
}

/// `SHOW CREATE USER <name> [FORMAT TEXT | JSON]`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ShowCreateUser {
    pub name: UserName,
    pub format: InspectionFormat,
}

impl ShowCreateUser {
    pub fn to_canonical_plexus(&self) -> String {
        format!(
            "SHOW CREATE USER {} FORMAT {};",
            self.name.as_str(),
            self.format.as_ref()
        )
    }
}

/// Effective access status of a committed cluster user account.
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
#[serde(rename_all = "snake_case")]
pub enum UserAccessStatus {
    Enabled,
    Disabled,
}

impl UserAccessStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
        }
    }
}

impl fmt::Display for UserAccessStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Typed refusal reasons for cluster user inspection reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserInspectionRefusal {
    /// Requested `LIMIT` is not positive or exceeds the session collection limit.
    InvalidLimit,
    /// Named user does not exist in the committed cluster directory.
    UserNotFound,
    /// A single-user inspection or minimal directory page exceeds session bounds.
    ReplyTooLarge,
}

impl UserInspectionRefusal {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidLimit => "invalid_limit",
            Self::UserNotFound => "user_not_found",
            Self::ReplyTooLarge => "reply_too_large",
        }
    }

    pub const fn default_message(self) -> &'static str {
        match self {
            Self::InvalidLimit => "requested user directory LIMIT exceeds the session limit",
            Self::UserNotFound => "user does not exist",
            Self::ReplyTooLarge => "user inspection reply exceeds the session limit",
        }
    }
}

impl fmt::Display for UserInspectionRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Invariant violations when constructing typed user inspection values.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum UserInspectionError {
    #[error("user directory entries must be strictly ascending by canonical name")]
    UnorderedDirectory,
    #[error("next_after cursor must match the last entry of a non-empty user directory page")]
    InvalidNextCursor,
    #[error("user labels violate their captured committed label policy")]
    InvalidLabels,
    #[error("redacted CREATE USER declaration does not match the user name and exact labels")]
    DeclarationMismatch,
}

/// One entry of a committed user directory page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserDirectoryEntry {
    pub name: UserName,
    pub status: UserAccessStatus,
}

/// One bounded page of the committed cluster user directory at one applied revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "UserDirectoryPageFields")]
pub struct UserDirectoryPage {
    revision: u64,
    users: Vec<UserDirectoryEntry>,
    next_after: Option<UserName>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserDirectoryPageFields {
    revision: u64,
    users: Vec<UserDirectoryEntry>,
    next_after: Option<UserName>,
}

impl TryFrom<UserDirectoryPageFields> for UserDirectoryPage {
    type Error = Report<UserInspectionError>;

    fn try_from(fields: UserDirectoryPageFields) -> Result<Self, Self::Error> {
        Self::new(fields.revision, fields.users, fields.next_after)
    }
}

impl UserDirectoryPage {
    pub fn new(
        revision: u64,
        users: Vec<UserDirectoryEntry>,
        next_after: Option<UserName>,
    ) -> error_stack::Result<Self, UserInspectionError> {
        if users.windows(2).any(|pair| pair[0].name >= pair[1].name) {
            return Err(Report::new(UserInspectionError::UnorderedDirectory));
        }
        if let Some(cursor) = &next_after
            && users.last().is_none_or(|last| &last.name != cursor)
        {
            return Err(Report::new(UserInspectionError::InvalidNextCursor));
        }
        Ok(Self {
            revision,
            users,
            next_after,
        })
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn users(&self) -> &[UserDirectoryEntry] {
        &self.users
    }

    pub fn next_after(&self) -> Option<&UserName> {
        self.next_after.as_ref()
    }

    /// Shrinks this page to its first `len` entries (`1 <= len < self.users.len()`) when the full
    /// page would exceed a session byte limit, setting `next_after` to the new last entry so a
    /// subsequent walk resumes strictly after it.
    pub fn truncated(&self, len: usize) -> Option<Self> {
        if len == 0 || len >= self.users.len() {
            return None;
        }
        let users = self.users[..len].to_vec();
        let next_after = users.last().map(|entry| entry.name.clone());
        Some(Self {
            revision: self.revision,
            users,
            next_after,
        })
    }
}

/// Authenticated login identity of the current session, kept distinct from any inspected target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CurrentUserInspection {
    pub current_user: UserName,
}

/// Single-user description captured at one applied revision under the committed label policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "UserDescriptionFields")]
pub struct UserDescription {
    name: UserName,
    status: UserAccessStatus,
    revision: u64,
    labels: EntityLabels,
    policy: EntityLabelPolicy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserDescriptionFields {
    name: UserName,
    status: UserAccessStatus,
    revision: u64,
    labels: EntityLabels,
    policy: EntityLabelPolicy,
}

impl TryFrom<UserDescriptionFields> for UserDescription {
    type Error = Report<UserInspectionError>;

    fn try_from(fields: UserDescriptionFields) -> Result<Self, Self::Error> {
        Self::new(
            fields.name,
            fields.status,
            fields.revision,
            fields.labels,
            fields.policy,
        )
    }
}

impl UserDescription {
    pub fn new(
        name: UserName,
        status: UserAccessStatus,
        revision: u64,
        labels: EntityLabels,
        policy: EntityLabelPolicy,
    ) -> error_stack::Result<Self, UserInspectionError> {
        labels
            .validate(&policy.limits)
            .change_context(UserInspectionError::InvalidLabels)?;
        Ok(Self {
            name,
            status,
            revision,
            labels,
            policy,
        })
    }

    pub fn name(&self) -> &UserName {
        &self.name
    }

    pub fn status(&self) -> UserAccessStatus {
        self.status
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn labels(&self) -> &EntityLabels {
        &self.labels
    }

    pub fn policy(&self) -> EntityLabelPolicy {
        self.policy
    }

    pub fn validate(&self) -> error_stack::Result<(), EntityLabelError> {
        self.labels.validate(&self.policy.limits)
    }
}

/// Renders the redacted public `CREATE USER` declaration for `name` and exact `labels`.
pub fn redacted_create_user_plexus(name: &UserName, labels: &EntityLabels) -> String {
    let creation = format!(
        "CREATE USER {} WITH PASSWORD {REDACTED_USER_PASSWORD_MARKER};",
        name.as_str()
    );
    crate::canonical::append_entity_labels(creation, labels)
}

/// Typed public creation declaration for one committed user, with separate access status.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "UserCreateDeclarationFields")]
pub struct UserCreateDeclaration {
    name: UserName,
    status: UserAccessStatus,
    revision: u64,
    labels: EntityLabels,
    policy: EntityLabelPolicy,
    declaration: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserCreateDeclarationFields {
    name: UserName,
    status: UserAccessStatus,
    revision: u64,
    labels: EntityLabels,
    policy: EntityLabelPolicy,
    declaration: String,
}

impl TryFrom<UserCreateDeclarationFields> for UserCreateDeclaration {
    type Error = Report<UserInspectionError>;

    fn try_from(fields: UserCreateDeclarationFields) -> Result<Self, Self::Error> {
        Self::from_parts(
            fields.name,
            fields.status,
            fields.revision,
            fields.labels,
            fields.policy,
            fields.declaration,
        )
    }
}

impl Serialize for UserCreateDeclaration {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut state = serializer.serialize_struct("UserCreateDeclaration", 6)?;
        state.serialize_field("name", &self.name)?;
        state.serialize_field("status", &self.status)?;
        state.serialize_field("revision", &self.revision)?;
        state.serialize_field("declaration", &self.declaration)?;
        state.serialize_field("labels", &self.labels)?;
        state.serialize_field("policy", &self.policy)?;
        state.end()
    }
}

impl UserCreateDeclaration {
    pub fn new(
        name: UserName,
        status: UserAccessStatus,
        revision: u64,
        labels: EntityLabels,
        policy: EntityLabelPolicy,
    ) -> error_stack::Result<Self, UserInspectionError> {
        labels
            .validate(&policy.limits)
            .change_context(UserInspectionError::InvalidLabels)?;
        let declaration = redacted_create_user_plexus(&name, &labels);
        Ok(Self {
            name,
            status,
            revision,
            labels,
            policy,
            declaration,
        })
    }

    pub fn from_parts(
        name: UserName,
        status: UserAccessStatus,
        revision: u64,
        labels: EntityLabels,
        policy: EntityLabelPolicy,
        declaration: String,
    ) -> error_stack::Result<Self, UserInspectionError> {
        let built = Self::new(name, status, revision, labels, policy)?;
        if built.declaration != declaration {
            return Err(Report::new(UserInspectionError::DeclarationMismatch));
        }
        Ok(built)
    }

    pub fn name(&self) -> &UserName {
        &self.name
    }

    pub fn status(&self) -> UserAccessStatus {
        self.status
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn labels(&self) -> &EntityLabels {
        &self.labels
    }

    pub fn policy(&self) -> EntityLabelPolicy {
        self.policy
    }

    pub fn declaration(&self) -> &str {
        &self.declaration
    }
}

/// Typed refusal carried on a failed user-inspection command outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserInspectionRefused {
    pub reason: UserInspectionRefusal,
    pub detail: Option<String>,
}

/// The single typed session result shared across `SHOW USERS`, `SHOW CURRENT USER`,
/// `DESCRIBE USER`, `SHOW CREATE USER`, and their typed refusals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UserInspection {
    Directory(UserDirectoryPage),
    CurrentUser(CurrentUserInspection),
    Description(UserDescription),
    CreateDeclaration(UserCreateDeclaration),
    Refused(UserInspectionRefused),
}

impl UserInspection {
    /// Renders this typed inspection in the requested command presentation format.
    pub fn render(&self, format: InspectionFormat) -> String {
        match format {
            InspectionFormat::Text => self.render_text(),
            InspectionFormat::Json => self.render_json(),
        }
    }

    /// Lossless JSON projection shared by the server and client bindings.
    pub fn render_json(&self) -> String {
        serde_json::to_string(self).assured("user inspection fields serialize as JSON values")
    }

    /// Human-readable text projection of this typed inspection.
    pub fn render_text(&self) -> String {
        match self {
            Self::Directory(page) => {
                let mut lines = vec![format!("revision: {}", page.revision())];
                if page.users().is_empty() {
                    lines.push("users: none".to_string());
                } else {
                    lines.push("users:".to_string());
                    for entry in page.users() {
                        lines.push(format!("- {} ({})", entry.name.as_str(), entry.status));
                    }
                }
                if let Some(next_after) = page.next_after() {
                    lines.push(format!("next_after: {}", next_after.as_str()));
                }
                lines.join("\n")
            }
            Self::CurrentUser(current) => {
                format!("current_user: {}", current.current_user.as_str())
            }
            Self::Description(description) => {
                let mut lines = vec![
                    format!("user: {}", description.name().as_str()),
                    format!("status: {}", description.status()),
                    format!("revision: {}", description.revision()),
                ];
                if description.labels().is_empty() {
                    lines.push("labels: none".to_string());
                } else {
                    lines.push("labels:".to_string());
                    for (key, value) in description.labels().iter() {
                        lines.push(format!(
                            "  {} = {}",
                            crate::canonical::render_string_literal(key.as_str()),
                            crate::canonical::render_string_literal(value)
                        ));
                    }
                }
                lines.join("\n")
            }
            Self::CreateDeclaration(created) => {
                format!(
                    "{}\nstatus: {}\nrevision: {}",
                    created.declaration(),
                    created.status(),
                    created.revision()
                )
            }
            Self::Refused(refused) => refused
                .detail
                .clone()
                .unwrap_or_else(|| refused.reason.default_message().to_string()),
        }
    }
}
