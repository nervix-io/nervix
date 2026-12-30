//! Outside the layer order: every answer with which Snowflake can refuse an insert reaches the
//! outcome the entity declares for it, from the answer's own text to the failure the host sees.

use std::num::NonZeroU64;

use http::StatusCode;
use nervix_arbitrary::Entropy;
use nervix_connector::EmitterWriteError;
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalOutcomeDeclaration, ExternalResponseCode,
    SNOWFLAKE_ERROR_CODES,
};
use serde_json::json;

use super::{
    outcome::{AttemptedWrite, Refusal},
    write_failure,
};
use crate::{
    client::SNOWFLAKE,
    sql_api::{Question, RequestError, StatementAnswer, StatementEnd},
};

/// Stands in the message of every answer, which can quote a row. No failure may show it.
const SECRET: &str = "secret-of-a-row";
const SQL_STATE_CHARACTERS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
/// The code of an answer that says nothing of how a statement ended.
const UNKNOWN_STATEMENT: &str = "000709";
const HANDLE: &str = "01b8f2a1-0000-1111-2222-333344445555";

/// An answer that refuses an insert: a failed statement, or a request that was not taken.
#[derive(Debug, Clone)]
struct Refused {
    status: u16,
    names_statement: bool,
    code: Option<String>,
    sql_state: Option<String>,
}

/// A refusal and the outcome it must reach.
struct Declared {
    refused: Refused,
    outcome: ConnectorOutcome,
}

/// The last `count` characters of an SQLSTATE, or all five of one.
fn sql_state(entropy: &mut Entropy<'_>, count: usize) -> String {
    let mut characters = String::new();
    for _ in 0..count {
        let index = entropy.count(SQL_STATE_CHARACTERS.len() - 1);
        characters.push(char::from(SQL_STATE_CHARACTERS[index]));
    }
    characters
}

/// One of Snowflake's six-digit codes, or none.
fn code(entropy: &mut Entropy<'_>) -> Option<String> {
    let code = format!("{:06}", entropy.up_to(999_999));
    (entropy.byte() % 4 != 1 && code != UNKNOWN_STATEMENT).then_some(code)
}

/// The outcome of the first declared answer that is `text` whole.
fn declared_whole(text: &str) -> Option<ConnectorOutcome> {
    for rule in SNOWFLAKE_ERROR_CODES.outcomes {
        if let ExternalResponseCode::Code(declared) = rule.answer
            && declared == text
        {
            return Some(rule.outcome);
        }
    }
    None
}

/// The outcome of the first declared class that `sql_state` belongs to.
fn declared_class(sql_state: &str) -> Option<ConnectorOutcome> {
    for rule in SNOWFLAKE_ERROR_CODES.outcomes {
        if let ExternalResponseCode::Class(class) = rule.answer
            && sql_state.starts_with(class)
        {
            return Some(rule.outcome);
        }
    }
    None
}

/// The outcome of an SQLSTATE: its own, or that of its class.
fn declared_sql_state(sql_state: &str) -> Option<ConnectorOutcome> {
    match declared_whole(sql_state) {
        Some(outcome) => Some(outcome),
        None => declared_class(sql_state),
    }
}

/// The outcome of the first declared HTTP status that is `status`.
fn declared_status(status: u16) -> Option<ConnectorOutcome> {
    for rule in SNOWFLAKE_ERROR_CODES.outcomes {
        if rule.answer == ExternalResponseCode::Number(status.into()) {
            return Some(rule.outcome);
        }
    }
    None
}

impl Refused {
    /// Whether the statement was taken and failed. The two statuses say so where the answer names
    /// the statement, and otherwise there was none.
    fn is_failed_statement(&self) -> bool {
        self.names_statement && matches!(self.status, 408 | 422)
    }

    /// Whether Snowflake says that it did not take the request.
    fn is_untaken_request(&self) -> bool {
        !self.is_failed_statement()
            && matches!(
                self.status,
                400 | 401 | 403 | 404 | 405 | 408 | 413 | 415 | 422 | 429
            )
    }

    /// Whether codes can stand beside the status, so that the answer is searched for them.
    fn can_have_codes(&self) -> bool {
        matches!(
            self.status,
            400 | 401 | 403 | 404 | 405 | 408 | 415 | 422 | 429 | 500 | 503 | 504
        )
    }

    /// The outcome the entity declares: that of Snowflake's own code, then that of the SQLSTATE,
    /// then that of the SQLSTATE's class, and then, for a refused request, that of its status. What
    /// is not declared is transient.
    fn declared_outcome(&self) -> ConnectorOutcome {
        let mut declared = None;
        if self.can_have_codes() {
            if let Some(code) = &self.code {
                declared = declared_whole(code);
            }
            if declared.is_none()
                && let Some(sql_state) = &self.sql_state
            {
                declared = declared_sql_state(sql_state);
            }
        }
        if declared.is_none() && !self.is_failed_statement() {
            declared = declared_status(self.status);
        }
        match declared {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// The code the failure is published with: Snowflake's own, with the SQLSTATE where there is
    /// one, or the status of a request that was refused without a code.
    fn published_code(&self) -> Option<String> {
        if self.can_have_codes()
            && let Some(code) = &self.code
        {
            return Some(match &self.sql_state {
                Some(sql_state) => format!("{code} ({sql_state})"),
                None => code.clone(),
            });
        }
        (!self.is_failed_statement()).then(|| self.status.to_string())
    }

    /// What is known of an insert after an attempt that got this answer. `may_have` says whether
    /// Snowflake may have taken it before.
    fn attempted(&self, may_have: bool) -> AttemptedWrite {
        let body = json!({
            "code": self.code,
            "sqlState": self.sql_state,
            "message": SECRET,
            "statementHandle": self.names_statement.then_some(HANDLE),
        });
        let body = body.to_string();
        let status = StatusCode::from_u16(self.status).expect("a status has three digits");
        let end = match StatementAnswer::read(Question::Submission, status, body.as_bytes()) {
            Ok(StatementAnswer::Failed(codes)) => Ok(StatementEnd::Failed(codes)),
            Ok(answer) => panic!("{self:?} is read as {answer:?}"),
            Err(unclear) => Err(unclear.change_context(RequestError::NoOutcome)),
        };
        AttemptedWrite::after(end, NonZeroU64::MIN, may_have)
    }

    fn check(&self, outcome: ConnectorOutcome, may_have: bool) {
        let is_known_not_written =
            self.is_failed_statement() || (self.is_untaken_request() && !may_have);
        let failure = match self.attempted(may_have) {
            AttemptedWrite::NotWritten(failure) if is_known_not_written => failure,
            AttemptedWrite::Open(failure) if !is_known_not_written => failure,
            attempted => panic!("{self:?} leaves the write {attempted:?}"),
        };
        let refusal = Refusal::beneath(&failure).expect("the failure is a refusal");
        assert_eq!(refusal.outcome(), outcome, "{self:?}");
        assert_eq!(refusal.is_too_large(), self.status == 413, "{self:?}");

        let connector = SNOWFLAKE.keyword();
        let published = write_failure(failure);
        let expected = match outcome {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured { connector },
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish { connector }
            }
        };
        assert_eq!(*published.current_context(), expected, "{self:?}");
        let code = published.downcast_ref::<ExternalErrorCode>();
        assert_eq!(
            code.map(ExternalErrorCode::as_str),
            self.published_code().as_deref(),
            "{self:?}"
        );
        let shown = format!("{published:#} {published:?}");
        assert!(!shown.contains(SECRET), "{shown}");
    }
}

/// Every declared answer, as an answer of Snowflake gives it, beside others that must not matter.
fn declared_refusals(entropy: &mut Entropy<'_>) -> Vec<Declared> {
    let declared = SNOWFLAKE_ERROR_CODES.outcomes;
    let mut refusals = Vec::with_capacity(declared.len());
    for (index, rule) in declared.iter().enumerate() {
        let hiding = |answer| ExternalOutcomeDeclaration::outcome_of(&declared[..index], answer);
        // Codes count for a failed statement and for a refused request.
        let names_statement = !entropy.flag();
        let status = match names_statement {
            true => entropy.pick([422, 408]),
            false => entropy.pick([422, 400, 401, 403, 404, 405, 408, 415, 429, 500, 503, 504]),
        };
        let other_code = code(entropy).filter(|code| declared_whole(code).is_none());
        let refused = match rule.answer {
            ExternalResponseCode::Number(status) => {
                assert_eq!(hiding(rule.answer), None, "{status} is declared twice");
                let other_state = sql_state(entropy, 5);
                Refused {
                    status: u16::try_from(status).expect("a status has three digits"),
                    names_statement: false,
                    code: other_code,
                    sql_state: Some(other_state)
                        .filter(|state| declared_sql_state(state).is_none()),
                }
            }
            ExternalResponseCode::Code(own) => {
                assert_eq!(
                    hiding(rule.answer),
                    None,
                    "{own} is hidden by a rule before it"
                );
                let (code, sql_state) = match own.len() {
                    6 => (Some(own.to_owned()), sql_state(entropy, 5)),
                    _ => (other_code, own.to_owned()),
                };
                Refused {
                    status,
                    names_statement,
                    code,
                    sql_state: Some(sql_state),
                }
            }
            ExternalResponseCode::Class(class) => {
                let within = format!("{class}{}", sql_state(entropy, 5 - class.len()));
                let within = Refused {
                    status,
                    names_statement,
                    code: other_code,
                    sql_state: Some(within),
                };
                // A whole SQLSTATE of the class may have an outcome of its own.
                let outcome = within.declared_outcome();
                refusals.push(Declared {
                    refused: within,
                    outcome,
                });
                continue;
            }
            other => panic!("Snowflake answers with codes and statuses, never with {other}"),
        };
        refusals.push(Declared {
            refused,
            outcome: rule.outcome,
        });
    }
    refusals
}

/// Any other refusal, of a statement or of a request.
fn any_refusal(entropy: &mut Entropy<'_>) -> Declared {
    let status = match entropy.byte() % 3 {
        0 => 422,
        1 => 408,
        _ => entropy.between(300..=599),
    };
    let refused = Refused {
        status: u16::try_from(status).expect("a status has three digits"),
        // A throttled answer that names a statement says that it still runs.
        names_statement: !entropy.flag() && status != 429,
        code: code(entropy),
        sql_state: (entropy.byte() % 4 != 1).then(|| sql_state(entropy, 5)),
    };
    let outcome = refused.declared_outcome();
    Declared { refused, outcome }
}

/// Each code, SQLSTATE, class and status the emitter's table names, and any other, reaches the
/// outcome the table declares for it through the emitter's own handling of a failed insert:
/// Snowflake's code decides first, then the SQLSTATE beside it, then the status of a refused
/// request, and what is not declared is transient. Only a failure that names its statement proves
/// that nothing was written whatever was sent before. The failure keeps the answer as its external
/// code and never shows its message, and no row of the table is hidden behind another.
#[test]
fn bolero_every_snowflake_answer_reaches_its_declared_outcome_through_a_failed_insert() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let (any, declared) = bytes.split_at(bytes.len() / 4);
            let mut refusals = declared_refusals(&mut Entropy::new(declared));
            refusals.push(any_refusal(&mut Entropy::new(any)));
            for Declared { refused, outcome } in refusals {
                for may_have in [false, true] {
                    refused.check(outcome, may_have);
                }
            }
        });
}
