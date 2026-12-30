//! Plexus statements that set a cluster user's password.
//!
//! Layer: vocabulary.
//! - **Owns.** The inputs that create a cluster user or change its password, including secret
//!   redaction and cleanup.
//! - **Depends on.** Vocabulary user names and entity labels.
//! - **Must not know.** Parsing, password verification or session lifetimes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns user credential statement inputs")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::UserName;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct CreateUser {
    pub name: UserName,
    pub password: String,
    pub labels: crate::EntityLabels,
}

impl std::fmt::Debug for CreateUser {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CreateUser")
            .field("name", &self.name)
            .field("password", &"<redacted>")
            .field("labels", &self.labels)
            .finish()
    }
}

impl Drop for CreateUser {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }
}

/// Replaces the password on one existing cluster account.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct SetUserPassword {
    pub name: UserName,
    pub password: String,
}

impl std::fmt::Debug for SetUserPassword {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SetUserPassword")
            .field("name", &self.name)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl Drop for SetUserPassword {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }
}

#[cfg(test)]
mod create_user_secret_tests {
    use super::*;

    #[test]
    fn create_user_debug_redacts_password() {
        let user = CreateUser {
            name: UserName::parse("sam").expect("valid user name"),
            password: "never-log-this-password".to_string(),
            labels: crate::EntityLabels::default(),
        };
        let rendered = format!("{user:?}");
        assert!(!rendered.contains("never-log-this-password"));
        assert!(rendered.contains("<redacted>"));
    }
}
