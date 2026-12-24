//! What each answer of an outside HTTP service means: the `ON RESPONSE` arms an HTTP request's
//! statement writes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The arms' Model, with the body some of them test and the clauses that say how it is
//!   read; the rules that make a list of arms complete, reachable and readable; and their canonical
//!   Plexus text.
//! - **Depends on.** The vocabulary's byte sizes and string literals.
//! - **Must not know.** The HTTP client library, how a request is sent, the engine that runs the
//!   arms' programs, or what the host does with each outcome.
//!
//! The statement, not Nervix, says what an answer means: services use statuses differently, some
//! answer `200` and say in the body that the request failed, and a table in Nervix's code would
//! guess. The arms are tried in written order and the first one decides whose statuses name the
//! answer's and whose `WHERE JAQ` condition, where it has one, the body satisfies; the last arm is
//! `ON RESPONSE ANY …`, so every answer has exactly one outcome and none is left to a hidden
//! default.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use error_stack::{Report, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::PayloadSizeLimit;

/// The keywords that open every arm.
pub const HTTP_RESPONSE_ARM_CLAUSE: &str = "ON RESPONSE";

/// The clause before the arms that says what the arms read an answer's body as.
pub const HTTP_RESPONSE_FORMAT_CLAUSE: &str = "RESPONSE FORMAT";

/// The clause that bounds what an emitter's arms read of an answer's body.
pub const HTTP_MAX_RESPONSE_SIZE_CLAUSE: &str = "MAX RESPONSE SIZE";

/// The clause an arm tests an answer's body with.
pub const HTTP_BODY_CONDITION_CLAUSE: &str = "WHERE JAQ";

/// The clause an arm takes the service's own error code from an answer's body with.
pub const HTTP_BODY_CODE_CLAUSE: &str = "CODE JAQ";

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
    /// state is shown, and the request is tried again on the retry cadence, whatever the service's
    /// `Retry-After` asks.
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

/// `RESPONSE FORMAT <format>`: what the arms that test an answer's body read it as, before their
/// JAQ programs run on it. A body holds one value of the format.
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
pub enum HttpResponseFormat {
    Json,
    Yaml,
    Toml,
    Xml,
    Cbor,
    /// The whole body as one string.
    Raw,
}

impl HttpResponseFormat {
    /// Every format, in the order a statement offers them.
    pub const ALL: [Self; 6] = [
        Self::Json,
        Self::Yaml,
        Self::Toml,
        Self::Xml,
        Self::Cbor,
        Self::Raw,
    ];

    /// The word `RESPONSE FORMAT` writes for this format.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Json => "JSON",
            Self::Yaml => "YAML",
            Self::Toml => "TOML",
            Self::Xml => "XML",
            Self::Cbor => "CBOR",
            Self::Raw => "RAW",
        }
    }
}

impl fmt::Display for HttpResponseFormat {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.keyword())
    }
}

/// How the arms that test an answer's body read it: the clauses a statement writes once, before its
/// first arm, exactly when an arm has a condition.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct HttpJudgedBody {
    pub format: HttpResponseFormat,
    /// `MAX RESPONSE SIZE <bytes>`: the most of a body an emitter's arms read, which an emitter
    /// always writes. A polling ingestor writes none: its `MAX BODY SIZE` bounds every body it
    /// reads.
    pub max_size: Option<PayloadSizeLimit>,
}

impl fmt::Display for HttpJudgedBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{HTTP_RESPONSE_FORMAT_CLAUSE} {}", self.format)?;
        match self.max_size {
            Some(size) => write!(formatter, " {HTTP_MAX_RESPONSE_SIZE_CLAUSE} {size}"),
            None => Ok(()),
        }
    }
}

/// `WHERE JAQ '<matcher>'` on an arm: the test it puts an answer's body to, with the program that
/// takes the service's own error code from the same body.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpBodyCondition {
    /// The JAQ matcher. The body satisfies it when the first value it yields is neither `null` nor
    /// `false`, as a signaling protocol's matchers are satisfied.
    pub matcher: String,
    /// `CODE JAQ '<program>'`: the JAQ program whose first value, a string or a number, is the
    /// answer's `error.external_code` in place of its status.
    pub code: Option<String>,
}

/// `ON RESPONSE <status>, … [WHERE JAQ '<matcher>'] <outcome> [CODE JAQ '<program>']`: one arm that
/// names statuses, at least one pattern.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseArm {
    pub statuses: Vec<HttpStatusPattern>,
    /// The test an answer of these statuses puts its body to before the arm decides it. Without
    /// one, the statuses alone decide and the arm reads no body.
    pub condition: Option<HttpBodyCondition>,
    pub outcome: HttpResponseOutcome,
}

impl HttpResponseArm {
    /// The arm as a statement writes it after `ON RESPONSE`.
    fn after_keywords(&self) -> String {
        let mut words = vec![
            self.statuses
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        ];
        if let Some(condition) = &self.condition {
            words.push(format!(
                "{HTTP_BODY_CONDITION_CLAUSE} {}",
                crate::string_literal(&condition.matcher)
            ));
        }
        words.push(self.outcome.to_string());
        if let Some(condition) = &self.condition
            && let Some(code) = &condition.code
        {
            words.push(format!(
                "{HTTP_BODY_CODE_CLAUSE} {}",
                crate::string_literal(code)
            ));
        }
        words.join(" ")
    }
}

/// The statement whose arms judge its answers, which decides the clause that bounds a body they
/// read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpResponseReader {
    /// An emitter reads a body only for its arms, within the `MAX RESPONSE SIZE` it writes beside
    /// their format.
    Emitter,
    /// A polling ingestor reads every body it decodes, within its `MAX BODY SIZE`, so its arms need
    /// no bound of their own.
    PollingIngestor,
}

/// Why a statement's `ON RESPONSE` arms cannot judge every answer exactly once, or cannot read the
/// bodies they test.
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
    #[error(
        "ON RESPONSE arm {arm} tests the body, but the statement does not say how to read it: \
         WHERE JAQ reads the body, so write RESPONSE FORMAT before the arms"
    )]
    FormatRequired { arm: usize },
    #[error(
        "RESPONSE FORMAT says how the arms read the body, but no ON RESPONSE arm reads it with \
         WHERE JAQ"
    )]
    FormatUnused,
    #[error(
        "the emitter's ON RESPONSE arms read the body, so write MAX RESPONSE SIZE after RESPONSE \
         FORMAT"
    )]
    SizeRequired,
    #[error(
        "a polling ingestor writes no MAX RESPONSE SIZE: its MAX BODY SIZE bounds every body it \
         reads"
    )]
    SizeRefused,
    #[error(
        "ON RESPONSE arm {arm} takes an error's code from the body with CODE JAQ, but an OK \
         answer is no error"
    )]
    CodeWithoutError { arm: usize },
}

/// The `ON RESPONSE` arms of one HTTP request's statement: how the arms that test a body read it,
/// the arms that name statuses, in written order, and the outcome of the last arm, `ON RESPONSE
/// ANY`, which every other answer takes.
///
/// The last arm is a field of its own, so every list judges every answer. [`Self::validate`] holds
/// the named statuses to ones a service can answer with, each reachable, and the clauses that say
/// how a body is read to the arms that read one; the grammar and the registry both call it, so a
/// stored list always is.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpResponseRules {
    /// `RESPONSE FORMAT <format> [MAX RESPONSE SIZE <bytes>]`, written exactly when an arm below has
    /// a condition.
    pub body: Option<HttpJudgedBody>,
    pub arms: Vec<HttpResponseArm>,
    /// `ON RESPONSE ANY <outcome>`: the outcome of every answer no arm above decides.
    pub any: HttpResponseOutcome,
}

impl HttpResponseRules {
    /// Holds the arms to statuses a service can answer with, at least one an arm, and no pattern an
    /// earlier pattern already decides; and, for a statement `reader` describes, the clauses that
    /// say how a body is read to the arms that read one. Arms are counted from 1, as a statement
    /// writes them.
    pub fn validate(
        &self,
        reader: HttpResponseReader,
    ) -> error_stack::Result<(), HttpResponseRulesError> {
        self.validate_statuses()?;
        self.validate_body(reader)
    }

    /// An arm without a condition decides every answer of its statuses, so no later pattern they
    /// cover is ever reached. An arm with one leaves the answers it does not match to the arms
    /// after it, and covers only its own later patterns.
    fn validate_statuses(&self) -> error_stack::Result<(), HttpResponseRulesError> {
        let mut decided: Vec<(HttpStatusPattern, usize)> = Vec::new();
        for (index, arm) in self.arms.iter().enumerate() {
            let position = index + 1;
            if arm.statuses.is_empty() {
                return Err(Report::new(HttpResponseRulesError::NoStatus {
                    arm: position,
                }));
            }
            let mut named: Vec<(HttpStatusPattern, usize)> = Vec::new();
            for pattern in &arm.statuses {
                pattern.validate()?;
                // A statement writes a handful of patterns, and the grammar holds all of them.
                let covered = decided
                    .iter()
                    .chain(&named)
                    .find(|(earlier, _)| earlier.covers(*pattern));
                if let Some((_, covered_by)) = covered {
                    return Err(Report::new(HttpResponseRulesError::Unreachable {
                        pattern: pattern.to_string(),
                        arm: position,
                        covered_by: *covered_by,
                    }));
                }
                named.push((*pattern, position));
            }
            if arm.condition.is_none() {
                decided.append(&mut named);
            }
        }
        Ok(())
    }

    /// The clauses before the arms say how a body is read, so they are written exactly when an arm
    /// tests one, and a code is taken from it only where the answer is an error that carries one.
    fn validate_body(
        &self,
        reader: HttpResponseReader,
    ) -> error_stack::Result<(), HttpResponseRulesError> {
        let mut first_condition = None;
        for (index, arm) in self.arms.iter().enumerate() {
            let position = index + 1;
            let Some(condition) = &arm.condition else {
                continue;
            };
            if first_condition.is_none() {
                first_condition = Some(position);
            }
            if condition.code.is_some() && arm.outcome == HttpResponseOutcome::Ok {
                return Err(Report::new(HttpResponseRulesError::CodeWithoutError {
                    arm: position,
                }));
            }
        }
        let refusal = match (first_condition, self.body) {
            (Some(arm), None) => HttpResponseRulesError::FormatRequired { arm },
            (None, Some(_)) => HttpResponseRulesError::FormatUnused,
            (None, None) => return Ok(()),
            (Some(_), Some(body)) => match (reader, body.max_size) {
                (HttpResponseReader::Emitter, Some(_))
                | (HttpResponseReader::PollingIngestor, None) => return Ok(()),
                (HttpResponseReader::Emitter, None) => HttpResponseRulesError::SizeRequired,
                (HttpResponseReader::PollingIngestor, Some(_)) => {
                    HttpResponseRulesError::SizeRefused
                }
            },
        };
        Err(Report::new(refusal))
    }

    /// Whether some arm tests the body of an answer, which `RESPONSE FORMAT` then says how to read.
    pub fn read_bodies(&self) -> bool {
        self.body.is_some()
    }

    /// One arm, `ON RESPONSE ANY <outcome>`, which gives every answer `outcome`.
    pub fn every_status(outcome: HttpResponseOutcome) -> Self {
        Self {
            body: None,
            arms: Vec::new(),
            any: outcome,
        }
    }

    /// The whole list as a statement writes it: how a body is read, where an arm tests one, then
    /// the arms one after another, the `ANY` arm last.
    pub fn to_canonical_plexus(&self) -> String {
        let mut clauses = Vec::new();
        if let Some(body) = self.body {
            clauses.push(body.to_string());
        }
        for arm in &self.arms {
            clauses.push(format!(
                "{HTTP_RESPONSE_ARM_CLAUSE} {}",
                arm.after_keywords()
            ));
        }
        clauses.push(format!("{HTTP_RESPONSE_ARM_CLAUSE} ANY {}", self.any));
        clauses.join(" ")
    }
}

#[cfg(test)]
#[path = "http_responses_tests.rs"]
mod tests;
