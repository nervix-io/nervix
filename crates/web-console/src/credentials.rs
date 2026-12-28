//! The credentials the page signs in with, and telling the session's task when they change.
//!
//! Layer: edges.
//!
//! - **Owns.** The page's one set of credentials, the news of their change, and whether the
//!   connection that was opened with some still uses them.
//! - **Depends on.** The page's announcements.
//! - **Must not know.** Sockets, frames, the sign-in form, or how a node checks credentials.
//!
//! The session's task waits for a sign-in, and gives up a connection whose credentials the page no
//! longer uses. Nothing else can tell it, so the credentials change only together with their
//! announcement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "owns the page's credentials and how its session learns that they changed"
    )
)]

use leptos::prelude::*;
use nervix_models::CredentialRevision;

use crate::announcement::{Announcement, Follower};

/// What the page signs in with, or nothing while it asks the operator.
#[derive(Clone, Copy)]
pub(crate) struct Credentials {
    token: RwSignal<Option<String>>,
    revision: RwSignal<Option<CredentialRevision>>,
    changed: Announcement,
}

impl Credentials {
    pub(crate) fn new(token: Option<String>) -> Self {
        Self {
            token: RwSignal::new(token),
            revision: RwSignal::new(None),
            changed: Announcement::new(),
        }
    }

    /// The credentials as the page's views and its other requests read them.
    pub(crate) fn token(self) -> ReadSignal<Option<String>> {
        self.token.read_only()
    }

    pub(crate) fn revision(self) -> ReadSignal<Option<CredentialRevision>> {
        self.revision.read_only()
    }

    /// Every connection opened with this sign-in must present the credential it first used.
    pub(crate) fn accept(self, revision: CredentialRevision) -> bool {
        if let Some(expected) = self.revision.get_untracked() {
            return expected == revision;
        }
        self.revision.set(Some(revision));
        true
    }

    pub(crate) fn sign_in(self, token: String) {
        self.replace(Some(token));
    }

    /// Forgets the credentials, so the page asks for others.
    pub(crate) fn sign_out(self) {
        self.replace(None);
    }

    fn replace(self, token: Option<String>) {
        if self.token.with_untracked(|current| *current != token) {
            self.revision.set(None);
        }
        self.token.set(token);
        self.changed.announce();
    }

    /// Follows the credentials for the session's task.
    pub(crate) fn follow(self) -> CredentialsFollower {
        CredentialsFollower {
            changed: self.changed.follow(),
            credentials: self,
        }
    }
}

/// The session task's view of the page's credentials.
pub(crate) struct CredentialsFollower {
    changed: Follower,
    credentials: Credentials,
}

impl CredentialsFollower {
    pub(crate) fn current(&self) -> Option<String> {
        self.credentials.token.get_untracked()
    }

    /// Whether the page still signs in with `token`.
    pub(crate) fn use_token(&self, token: &str) -> bool {
        self.credentials
            .token
            .with_untracked(|current| current.as_deref() == Some(token))
    }

    /// Waits until the operator signed in.
    pub(crate) async fn signed_in(&mut self) {
        while self.credentials.token.with_untracked(Option::is_none) {
            self.changed.changed().await;
        }
    }

    /// Waits until the page signs in with something else than `token`, or with nothing.
    pub(crate) async fn replaced(&mut self, token: &str) {
        while self.use_token(token) {
            self.changed.changed().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;

    #[test]
    fn a_sign_in_ends_the_wait_of_a_page_without_credentials() {
        Owner::new().with(|| {
            let credentials = Credentials::new(None);
            let mut follower = credentials.follow();
            let mut waiting = Box::pin(follower.signed_in());
            assert!(waiting.as_mut().now_or_never().is_none());
            credentials.sign_in("operator".to_string());
            assert!(waiting.as_mut().now_or_never().is_some());
            drop(waiting);
            assert_eq!(follower.current().as_deref(), Some("operator"));
        });
    }

    #[test]
    fn a_connection_outlives_every_announcement_that_leaves_its_credentials_in_place() {
        Owner::new().with(|| {
            let credentials = Credentials::new(None);
            let mut follower = credentials.follow();
            // The sign-in this connection was opened with is still announced when it starts to
            // wait.
            credentials.sign_in("operator".to_string());
            let mut waiting = std::pin::pin!(follower.replaced("operator"));
            assert!(waiting.as_mut().now_or_never().is_none());
            credentials.sign_in("operator".to_string());
            assert!(waiting.as_mut().now_or_never().is_none());
            credentials.sign_out();
            assert!(waiting.as_mut().now_or_never().is_some());
        });
    }

    #[test]
    fn other_credentials_end_a_connection_that_was_not_waiting_when_they_came() {
        Owner::new().with(|| {
            let credentials = Credentials::new(Some("operator".to_string()));
            let mut follower = credentials.follow();
            credentials.sign_in("another".to_string());
            assert!(!follower.use_token("operator"));
            assert!(follower.use_token("another"));
            assert!(follower.replaced("operator").now_or_never().is_some());
            assert!(follower.replaced("another").now_or_never().is_none());
        });
    }
}
