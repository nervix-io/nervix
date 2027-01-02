//! Outside the layer order: what the front issued and what reached it.
//!
//! - **Owns.** The tokens, the requests to act as an account, the appends and the violations of one
//!   scenario, in the order they came.
//! - **Depends on.** The monotonic clock.
//! - **Must not know.** What a scenario expects of them.

use std::{collections::BTreeSet, time::Duration};

use nervix_primitives::time::Instant;

/// Whose rights a token carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenKind {
    /// The machine's own.
    Machine,
    /// Those of the service account the machine acts as.
    Account,
}

/// A token the stand-ins issued.
#[derive(Clone, Debug)]
pub struct IssuedToken {
    pub value: String,
    /// The machine that got the token: from its own metadata server, or from the IAM service under
    /// its own token.
    pub machine: String,
    /// The service account the token acts as, or `None` for the machine's own token.
    pub acts_as: Option<String>,
    pub scopes: BTreeSet<String>,
    pub issued: Instant,
    pub expires: Instant,
    pub revoked: bool,
}

impl IssuedToken {
    #[must_use]
    pub fn kind(&self) -> TokenKind {
        match self.acts_as {
            None => TokenKind::Machine,
            Some(_) => TokenKind::Account,
        }
    }
}

/// One request to act as a service account.
#[derive(Clone, Debug)]
pub struct AccountRequest {
    pub account: String,
    pub scopes: Vec<String>,
    pub delegates: Vec<String>,
    pub lifetime: Option<String>,
    /// Whether the service gave out a token, or `None` while the request has no answer.
    pub granted: Option<bool>,
}

/// One append that reached BigQuery.
#[derive(Clone, Debug)]
pub struct AppendRecord {
    /// The account token the append carried.
    pub token: String,
    pub rows: usize,
    /// How long that token was still valid when the append arrived.
    pub remaining: Duration,
    pub end: AppendEnd,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppendEnd {
    /// The append has no answer yet.
    Pending,
    /// BigQuery answered it.
    Answered,
    /// The client left before the answer.
    Abandoned,
}

/// What reached the stand-ins so far.
#[derive(Clone, Debug, Default)]
pub struct Record {
    /// Every token, in the order they were issued.
    pub tokens: Vec<IssuedToken>,
    /// Every request to act as an account, in the order they arrived.
    pub account_requests: Vec<AccountRequest>,
    /// How many requests described a table, whatever the answer.
    pub lookups: usize,
    /// Every append whose token BigQuery admitted, in the order they arrived.
    pub appends: Vec<AppendRecord>,
    /// How many appends BigQuery refused for their token or its account.
    pub refused_appends: usize,
    /// What no client has a reason to do, such as showing a token to the wrong service.
    pub violations: Vec<String>,
}

impl Record {
    /// Every token of `kind`, in the order they were issued.
    pub fn tokens_of(&self, kind: TokenKind) -> impl Iterator<Item = &IssuedToken> {
        self.tokens.iter().filter(move |token| token.kind() == kind)
    }

    /// How many rows the appends BigQuery admitted carried together.
    #[must_use]
    pub fn appended_rows(&self) -> usize {
        self.appends.iter().map(|append| append.rows).sum()
    }

    /// The token `value`. A scenario issues a few dozen at most, so a scan finds it.
    #[must_use]
    pub fn token(&self, value: &str) -> Option<&IssuedToken> {
        self.tokens.iter().find(|token| token.value == value)
    }
}
