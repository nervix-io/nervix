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

use error_stack::{Report, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The keywords that open every arm.
pub const HTTP_RESPONSE_ARM_CLAUSE: &str = "ON RESPONSE";

/// The lowest final status an arm can name.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "RFC 9110 section 15 starts the status codes at 100")
)]
pub const HTTP_LOWEST_STATUS: u16 = 100;

/// The highest final status an arm can name. The HTTP client refuses any other answer before it is
/// classified.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "RFC 9110 section 15 ends the status codes at 599")
)]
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

/// Why text does not name a status pattern.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "pure conversion of the text of one status pattern an arm writes"
    )
)]
#[error("'{text}' is not an HTTP status such as 409 or a hundred such as 4xx")]
pub struct HttpStatusPatternError {
    pub text: String,
}

impl std::str::FromStr for HttpStatusPattern {
    type Err = Report<HttpStatusPatternError>;

    /// `409`: three digits; `4xx`: one digit and `xx` in either case. The pattern is not yet held
    /// to the statuses a service answers with, which [`HttpResponseRules::validate`] does.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let refused = || {
            Report::new(HttpStatusPatternError {
                text: text.to_string(),
            })
        };
        let all_digits =
            |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        if let [digit, suffix @ ..] = text.as_bytes()
            && suffix.eq_ignore_ascii_case(b"xx")
            && digit.is_ascii_digit()
        {
            let value = digit.checked_sub(b'0').ok_or_else(refused)?;
            return Ok(Self::Hundred(value));
        }
        if text.len() == 3 && all_digits(text) {
            let status = text
                .parse::<u16>()
                .change_context_lazy(|| HttpStatusPatternError {
                    text: text.to_string(),
                })?;
            return Ok(Self::Status(status));
        }
        Err(refused())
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

/// `ON RESPONSE <status>, … <outcome>`: one arm that names statuses, at least one pattern.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseArm {
    pub statuses: Vec<HttpStatusPattern>,
    pub outcome: HttpResponseOutcome,
}

impl HttpResponseArm {
    fn matches(&self, status: u16) -> bool {
        self.statuses.iter().any(|pattern| pattern.matches(status))
    }

    /// The statuses and outcome, as the arm writes them after `ON RESPONSE`.
    fn after_keywords(&self) -> String {
        let statuses = self
            .statuses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        format!("{statuses} {}", self.outcome)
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

/// The `ON RESPONSE` arms of one HTTP request's statement: the arms that name statuses, in written
/// order, and the outcome of the last arm, `ON RESPONSE ANY`, which every other status takes.
///
/// The last arm is a field of its own, so every list judges every status. [`Self::validate`] holds
/// the named statuses to ones a service can answer with, each reachable; the grammar and the
/// registry both call it, so a stored list always is.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseRules {
    pub arms: Vec<HttpResponseArm>,
    /// `ON RESPONSE ANY <outcome>`: the outcome of every status no arm above names.
    pub any: HttpResponseOutcome,
}

impl HttpResponseRules {
    /// Holds the arms to statuses a service can answer with, at least one an arm, and no pattern
    /// an earlier pattern already names. Arms are counted from 1, as a statement writes them.
    pub fn validate(&self) -> error_stack::Result<(), HttpResponseRulesError> {
        let mut written: Vec<(HttpStatusPattern, usize)> = Vec::new();
        for (index, arm) in self.arms.iter().enumerate() {
            let position = index + 1;
            if arm.statuses.is_empty() {
                return Err(Report::new(HttpResponseRulesError::NoStatus {
                    arm: position,
                }));
            }
            for pattern in &arm.statuses {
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

    /// The outcome of a final `status`: that of the first arm whose statuses match it, or the
    /// `ANY` arm's.
    pub fn outcome_of(&self, status: u16) -> HttpResponseOutcome {
        match self.arms.iter().find(|arm| arm.matches(status)) {
            Some(arm) => arm.outcome,
            None => self.any,
        }
    }

    /// One arm, `ON RESPONSE ANY <outcome>`, which gives every status `outcome`.
    pub fn every_status(outcome: HttpResponseOutcome) -> Self {
        Self {
            arms: Vec::new(),
            any: outcome,
        }
    }

    /// The arms as a statement writes them, one after another.
    pub fn to_canonical_plexus(&self) -> String {
        format!("{HTTP_RESPONSE_ARM_CLAUSE} {}", self.option_value())
    }

    /// The arms as the declared `ON RESPONSE` option writes them after its own first keywords: the
    /// first arm's statuses and outcome, then every later arm whole, the `ANY` arm last.
    pub fn option_value(&self) -> String {
        let mut arms = self
            .arms
            .iter()
            .map(HttpResponseArm::after_keywords)
            .collect::<Vec<_>>();
        arms.push(format!("ANY {}", self.any));
        arms.join(&format!(" {HTTP_RESPONSE_ARM_CLAUSE} "))
    }
}

#[cfg(test)]
#[path = "http_responses_tests.rs"]
mod tests;
