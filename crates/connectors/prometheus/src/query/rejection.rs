//! A query the Prometheus API refused, in its own words.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** What a refusal says: the status of its answer, the API's `errorType` and its message,
//!   each as the answer states it.
//! - **Depends on.** The error types the Prometheus vocabulary declares and `reqwest`'s status code.
//! - **Must not know.** How an answer is read, what a refusal means for its poll, or how the host
//!   waits after one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::fmt;

use nervix_models::PrometheusErrorType;
use reqwest::StatusCode;

/// Why the API refused a query, in its own words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrometheusRejection {
    pub status: StatusCode,
    pub error_type: RejectionErrorType,
    /// The API's message, as long as it wrote it within `MAX BODY SIZE`.
    pub error: String,
}

impl fmt::Display for PrometheusRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            status,
            error_type,
            error,
        } = self;
        write!(formatter, "HTTP status {status}: {error_type}: {error}")
    }
}

/// The `errorType` of a refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectionErrorType {
    /// A word the vocabulary declares.
    Declared(PrometheusErrorType),
    /// Any other word, as it was written. Other servers that answer the same API have words of their
    /// own.
    Other(String),
}

impl RejectionErrorType {
    pub(super) fn as_str(&self) -> &str {
        match self {
            Self::Declared(error_type) => error_type.into(),
            Self::Other(word) => word,
        }
    }
}

impl From<String> for RejectionErrorType {
    fn from(word: String) -> Self {
        let Ok(error_type) = word.parse::<PrometheusErrorType>() else {
            return Self::Other(word);
        };
        Self::Declared(error_type)
    }
}

impl fmt::Display for RejectionErrorType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
