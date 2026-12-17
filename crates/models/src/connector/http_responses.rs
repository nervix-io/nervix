//! What each answer of an outside HTTP service means: the `ON RESPONSE` arms an HTTP request's
//! statement writes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The arms' Model, the rules that make a list of arms complete and reachable, the
//!   one reading of a final status through them, and their canonical Plexus text.
//! - **Depends on.** Nothing beyond the Model derives.
//! - **Must not know.** The HTTP client library, how a request is sent, or what the host does
//!   with each outcome.
//!
//! The statement, not Nervix, says what an answer means: services use statuses differently, and a
//! table in Nervix's code would guess. The arms are tried in written order and the first one
//! whose statuses match decides; the last arm is `ON RESPONSE ANY …`, so every final status has
//! exactly one outcome and none is left to a hidden default.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The keywords that open every arm.
pub const HTTP_RESPONSE_ARM_CLAUSE: &str = "ON RESPONSE";

/// The lowest final status an arm can name.
pub const HTTP_LOWEST_STATUS: u16 = 100;

/// The highest final status an arm can name. The HTTP client refuses any other answer before it is
/// classified.
pub const HTTP_HIGHEST_STATUS: u16 = 599;

/// The statuses one written pattern names: one status, or every status of one hundred.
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
pub enum HttpStatusPattern {
    /// One status, written as its three digits, such as `409`.
    Status(u16),
    /// Every status of one hundred, written as its digit and `xx`, such as `4xx`. Holds the digit.
    Hundred(u8),
}

impl HttpStatusPattern {
    /// Whether `status` is one this pattern names.
    pub fn matches(self, status: u16) -> bool {
        match self {
            Self::Status(named) => named == status,
            Self::Hundred(digit) => status / 100 == u16::from(digit),
        }
    }

    /// Whether every status `other` names is one this pattern names too.
    pub fn covers(self, other: Self) -> bool {
        match other {
            Self::Status(status) => self.matches(status),
            Self::Hundred(digit) => self == Self::Hundred(digit),
        }
    }

    /// Holds the pattern to a final status a service can answer with.
    fn validate(self) -> error_stack::Result<(), HttpResponseRulesError> {
        let valid = match self {
            Self::Status(status) => (HTTP_LOWEST_STATUS..=HTTP_HIGHEST_STATUS).contains(&status),
            Self::Hundred(digit) => {
                (HTTP_LOWEST_STATUS / 100..=HTTP_HIGHEST_STATUS / 100).contains(&u16::from(digit))
            }
        };
        if valid {
            return Ok(());
        }
        Err(Report::new(HttpResponseRulesError::NotAStatus {
            pattern: self.to_string(),
        }))
    }
}

impl fmt::Display for HttpStatusPattern {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Status(status) => write!(formatter, "{status}"),
            Self::Hundred(digit) => write!(formatter, "{digit}xx"),
        }
    }
}

/// The statuses one arm names.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpResponseStatuses {
    /// `ANY`: every status, written only on the last arm.
    Any,
    /// `<pattern>, …`: the statuses the patterns name, at least one pattern.
    Listed(Vec<HttpStatusPattern>),
}

impl HttpResponseStatuses {
    fn matches(&self, status: u16) -> bool {
        match self {
            Self::Any => true,
            Self::Listed(patterns) => patterns.iter().any(|pattern| pattern.matches(status)),
        }
    }
}

impl fmt::Display for HttpResponseStatuses {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => formatter.write_str("ANY"),
            Self::Listed(patterns) => {
                for (position, pattern) in patterns.iter().enumerate() {
                    if position > 0 {
                        formatter.write_str(", ")?;
                    }
                    write!(formatter, "{pattern}")?;
                }
                Ok(())
            }
        }
    }
}

/// What an answer means, and so what Nervix does with it. These are the outcomes every connector
/// sorts its outside answers into, plus `OK`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum HttpResponseOutcome {
    /// `OK`: the request succeeded. An emitter's record is delivered; a poll's body is its data.
    Ok,
    /// `RETRY`: a failure that may pass. The request is tried again under the retry policy or on
    /// the next poll, honouring the service's `Retry-After`, and becomes an error only when the
    /// retry policy gives up.
    Retry,
    /// `MISCONFIGURED`: the request as configured is wrong. The work is kept, the misconfigured
    /// state is shown, and the request is tried again at the slowest cadence.
    Misconfigured,
    /// `REFUSED`: the service refuses this data for good, a `refused` error at once.
    Refused,
    /// `REFUSED AS DESTINATION LIMIT`: the service refuses this data as larger than it takes, a
    /// `destination_limit` error at once.
    RefusedAsDestinationLimit,
}

impl HttpResponseOutcome {
    /// Every outcome, in the order an arm offers them.
    pub const ALL: [Self; 5] = [
        Self::Ok,
        Self::Retry,
        Self::Misconfigured,
        Self::Refused,
        Self::RefusedAsDestinationLimit,
    ];

    /// The words an arm writes for this outcome.
    pub const fn keywords(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Retry => "RETRY",
            Self::Misconfigured => "MISCONFIGURED",
            Self::Refused => "REFUSED",
            Self::RefusedAsDestinationLimit => "REFUSED AS DESTINATION LIMIT",
        }
    }
}

impl fmt::Display for HttpResponseOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.keywords())
    }
}

/// `ON RESPONSE <statuses> <outcome>`: one arm.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseArm {
    pub statuses: HttpResponseStatuses,
    pub outcome: HttpResponseOutcome,
}

impl fmt::Display for HttpResponseArm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{HTTP_RESPONSE_ARM_CLAUSE} {} {}",
            self.statuses, self.outcome
        )
    }
}

/// Why a statement's `ON RESPONSE` arms cannot judge every answer exactly once.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "pure validation of the response arms an HTTP request's statement writes"
    )
)]
pub enum HttpResponseRulesError {
    #[error("it writes no ON RESPONSE arm; the last arm must be ON RESPONSE ANY")]
    Empty,
    #[error("its last ON RESPONSE arm must name ANY, so that every status has an outcome")]
    MissingFinalAny,
    #[error("ON RESPONSE arm {arm} names ANY, which only the last arm can name")]
    AnyBeforeLast { arm: usize },
    #[error("ON RESPONSE arm {arm} names no status")]
    NoStatus { arm: usize },
    #[error("'{pattern}' is not an HTTP status from 100 to 599 or a hundred from 1xx to 5xx")]
    NotAStatus { pattern: String },
    #[error(
        "'{pattern}' in ON RESPONSE arm {arm} can never match: arm {covered_by} already names it"
    )]
    Unreachable {
        pattern: String,
        arm: usize,
        covered_by: usize,
    },
}

/// The `ON RESPONSE` arms of one HTTP request's statement, in written order.
///
/// A statement's list is complete: it holds at least one arm, only its last arm names `ANY`, and
/// every pattern can match a status no earlier pattern names. [`Self::validate`] holds a list to
/// that; the grammar and the registry both call it, so a stored list always is.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseRules {
    pub arms: Vec<HttpResponseArm>,
}

impl HttpResponseRules {
    /// Holds the arms to a complete list: at least one arm, `ANY` on the last arm and nowhere
    /// else, statuses a service can answer with, and no pattern an earlier pattern already names.
    /// Arms are counted from 1, as a statement writes them.
    pub fn validate(&self) -> error_stack::Result<(), HttpResponseRulesError> {
        let Some((last, earlier)) = self.arms.split_last() else {
            return Err(Report::new(HttpResponseRulesError::Empty));
        };
        if last.statuses != HttpResponseStatuses::Any {
            return Err(Report::new(HttpResponseRulesError::MissingFinalAny));
        }
        let mut written: Vec<(HttpStatusPattern, usize)> = Vec::new();
        for (index, arm) in earlier.iter().enumerate() {
            let position = index + 1;
            let HttpResponseStatuses::Listed(patterns) = &arm.statuses else {
                return Err(Report::new(HttpResponseRulesError::AnyBeforeLast {
                    arm: position,
                }));
            };
            if patterns.is_empty() {
                return Err(Report::new(HttpResponseRulesError::NoStatus {
                    arm: position,
                }));
            }
            for pattern in patterns {
                pattern.validate()?;
                if let Some((_, covered_by)) =
                    written.iter().find(|(earlier, _)| earlier.covers(*pattern))
                {
                    return Err(Report::new(HttpResponseRulesError::Unreachable {
                        pattern: pattern.to_string(),
                        arm: position,
                        covered_by: *covered_by,
                    }));
                }
                written.push((*pattern, position));
            }
        }
        Ok(())
    }

    /// The outcome of a final `status`: that of the first arm whose statuses match it. A complete
    /// list ends with `ANY`, so only a list [`Self::validate`] refuses can match nothing.
    pub fn outcome_of(&self, status: u16) -> Option<HttpResponseOutcome> {
        self.arms
            .iter()
            .find(|arm| arm.statuses.matches(status))
            .map(|arm| arm.outcome)
    }

    /// One arm, `ON RESPONSE ANY <outcome>`, which gives every status `outcome`.
    pub fn every_status(outcome: HttpResponseOutcome) -> Self {
        Self {
            arms: vec![HttpResponseArm {
                statuses: HttpResponseStatuses::Any,
                outcome,
            }],
        }
    }

    /// The arms as a statement writes them, one after another.
    pub fn to_canonical_plexus(&self) -> String {
        format!("{HTTP_RESPONSE_ARM_CLAUSE} {}", self.option_value())
    }

    /// The arms as the declared `ON RESPONSE` option writes them after its own first keywords: the
    /// first arm's statuses and outcome, then every later arm whole.
    pub fn option_value(&self) -> String {
        let mut words = Vec::new();
        for (position, arm) in self.arms.iter().enumerate() {
            if position == 0 {
                words.push(format!("{} {}", arm.statuses, arm.outcome));
            } else {
                words.push(arm.to_string());
            }
        }
        words.join(" ")
    }
}

#[cfg(test)]
#[path = "http_responses_tests.rs"]
mod tests;
