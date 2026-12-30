//! Independently retained host access to a typed cluster user inspection.
//!
//! Layer: edges.
//! - **Owns.** Stable host enums, getters and indexed access to one typed `UserInspection`
//!   (directory page, current authenticated user, single-user description, redacted creation
//!   declaration or refusal).
//! - **Depends on.** The verified user-inspection vocabulary, lossless JSON projection and host
//!   failures.
//! - **Must not know.** Display parsing, password credentials, command routing or execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns retained cluster user inspection host handles")
)]

use meticulous::OptionExt as _;
use nervix_models::{EntityLabelPolicy, EntityLabels, LabelKey, UserDirectoryEntry};
use nervix_primitives::sync::Arc;

use crate::{Failure, FailureKind};

/// Which typed user-inspection variant an outcome carries, with stable FFI discriminants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum UserInspectionKind {
    Directory = 1,
    CurrentUser = 2,
    Description = 3,
    CreateDeclaration = 4,
    Refused = 5,
}

/// Effective access status of a committed user account, with stable FFI discriminants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum UserAccessStatus {
    Enabled = 1,
    Disabled = 2,
}

impl From<nervix_models::UserAccessStatus> for UserAccessStatus {
    fn from(status: nervix_models::UserAccessStatus) -> Self {
        match status {
            nervix_models::UserAccessStatus::Enabled => Self::Enabled,
            nervix_models::UserAccessStatus::Disabled => Self::Disabled,
        }
    }
}

/// Why a cluster user inspection was refused, with stable FFI discriminants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum UserInspectionRefusal {
    InvalidLimit = 1,
    UserNotFound = 2,
    ReplyTooLarge = 3,
}

impl From<nervix_models::UserInspectionRefusal> for UserInspectionRefusal {
    fn from(refusal: nervix_models::UserInspectionRefusal) -> Self {
        match refusal {
            nervix_models::UserInspectionRefusal::InvalidLimit => Self::InvalidLimit,
            nervix_models::UserInspectionRefusal::UserNotFound => Self::UserNotFound,
            nervix_models::UserInspectionRefusal::ReplyTooLarge => Self::ReplyTooLarge,
        }
    }
}

#[derive(Debug)]
struct CapturedUserInspection {
    value: nervix_models::UserInspection,
    label_keys: Vec<LabelKey>,
    json: String,
}

/// Independently retained handle to one typed cluster user inspection.
#[derive(Debug, Clone)]
pub struct UserInspection {
    captured: Arc<CapturedUserInspection>,
}

impl UserInspection {
    pub fn new(value: nervix_models::UserInspection) -> Self {
        let label_keys = match &value {
            nervix_models::UserInspection::Description(description) => description
                .labels()
                .iter()
                .map(|(key, _)| key.clone())
                .collect(),
            nervix_models::UserInspection::CreateDeclaration(created) => created
                .labels()
                .iter()
                .map(|(key, _)| key.clone())
                .collect(),
            _ => Vec::new(),
        };
        let json = nervix_client_core::wire::user_inspection_json(&value);
        Self {
            captured: Arc::new(CapturedUserInspection {
                value,
                label_keys,
                json,
            }),
        }
    }

    pub fn value(&self) -> &nervix_models::UserInspection {
        &self.captured.value
    }

    pub fn json(&self) -> &str {
        &self.captured.json
    }

    pub fn kind(&self) -> UserInspectionKind {
        match self.value() {
            nervix_models::UserInspection::Directory(_) => UserInspectionKind::Directory,
            nervix_models::UserInspection::CurrentUser(_) => UserInspectionKind::CurrentUser,
            nervix_models::UserInspection::Description(_) => UserInspectionKind::Description,
            nervix_models::UserInspection::CreateDeclaration(_) => {
                UserInspectionKind::CreateDeclaration
            }
            nervix_models::UserInspection::Refused(_) => UserInspectionKind::Refused,
        }
    }

    pub fn revision(&self) -> Option<u64> {
        match self.value() {
            nervix_models::UserInspection::Directory(page) => Some(page.revision()),
            nervix_models::UserInspection::Description(description) => Some(description.revision()),
            nervix_models::UserInspection::CreateDeclaration(created) => Some(created.revision()),
            nervix_models::UserInspection::CurrentUser(_)
            | nervix_models::UserInspection::Refused(_) => None,
        }
    }

    /// The authenticated login name reported by `SHOW CURRENT USER`, kept distinct from any
    /// inspected target name.
    pub fn current_user(&self) -> Option<&str> {
        match self.value() {
            nervix_models::UserInspection::CurrentUser(current) => {
                Some(current.current_user.as_str())
            }
            _ => None,
        }
    }

    /// The canonical name of an inspected target (`DESCRIBE USER` or `SHOW CREATE USER`).
    pub fn name(&self) -> Option<&str> {
        match self.value() {
            nervix_models::UserInspection::Description(description) => {
                Some(description.name().as_str())
            }
            nervix_models::UserInspection::CreateDeclaration(created) => {
                Some(created.name().as_str())
            }
            _ => None,
        }
    }

    pub fn status(&self) -> Option<UserAccessStatus> {
        match self.value() {
            nervix_models::UserInspection::Description(description) => {
                Some(description.status().into())
            }
            nervix_models::UserInspection::CreateDeclaration(created) => {
                Some(created.status().into())
            }
            _ => None,
        }
    }

    pub fn declaration(&self) -> Option<&str> {
        match self.value() {
            nervix_models::UserInspection::CreateDeclaration(created) => {
                Some(created.declaration())
            }
            _ => None,
        }
    }

    pub fn next_after(&self) -> Option<&str> {
        match self.value() {
            nervix_models::UserInspection::Directory(page) => {
                page.next_after().map(nervix_models::UserName::as_str)
            }
            _ => None,
        }
    }

    pub fn users(&self) -> &[UserDirectoryEntry] {
        match self.value() {
            nervix_models::UserInspection::Directory(page) => page.users(),
            _ => &[],
        }
    }

    pub fn user_count(&self) -> usize {
        self.users().len()
    }

    pub fn user_entry(&self, index: usize) -> Result<(&str, UserAccessStatus), Failure> {
        let entry = self.users().get(index).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the user directory page has no entry at that index",
            )
        })?;
        Ok((entry.name.as_str(), entry.status.into()))
    }

    pub fn labels(&self) -> Option<&EntityLabels> {
        match self.value() {
            nervix_models::UserInspection::Description(description) => Some(description.labels()),
            nervix_models::UserInspection::CreateDeclaration(created) => Some(created.labels()),
            _ => None,
        }
    }

    pub fn label_count(&self) -> usize {
        self.captured.label_keys.len()
    }

    pub fn label_entry(&self, index: usize) -> Result<(&str, &str), Failure> {
        let key = self.captured.label_keys.get(index).ok_or_else(|| {
            Failure::new(
                FailureKind::InvalidArgument,
                "the user inspection has no label at that index",
            )
        })?;
        let labels = self
            .labels()
            .assured("label keys are populated only for user variants carrying labels");
        let value = labels
            .get(key.as_str())
            .assured("label keys were constructed from this immutable map");
        Ok((key.as_str(), value))
    }

    pub fn policy(&self) -> Option<EntityLabelPolicy> {
        match self.value() {
            nervix_models::UserInspection::Description(description) => Some(description.policy()),
            nervix_models::UserInspection::CreateDeclaration(created) => Some(created.policy()),
            _ => None,
        }
    }

    pub fn policy_revision(&self) -> Option<u64> {
        self.policy().map(|policy| policy.revision.get())
    }

    pub fn refusal(&self) -> Option<UserInspectionRefusal> {
        match self.value() {
            nervix_models::UserInspection::Refused(refused) => Some(refused.reason.into()),
            _ => None,
        }
    }

    pub fn refusal_detail(&self) -> Option<&str> {
        match self.value() {
            nervix_models::UserInspection::Refused(refused) => refused.detail.as_deref(),
            _ => None,
        }
    }
}
