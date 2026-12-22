//! The grammar of the `ON RESPONSE` arms an HTTP request's statement writes.
//!
//! Layer: language.
//! - **Owns.** The clauses that say how the arms read an answer's body; an arm's statuses, its
//!   condition on that body, its outcome words and the code it takes from the body; and the list of
//!   arms, which ends with the one arm that names `ANY`.
//! - **Depends on.** Shared language tokens and the vocabulary's arm Models and their validation.
//! - **Must not know.** Which HTTP statement holds the arms, how a request is sent, how a JAQ
//!   program is compiled, or what the host does with an outcome.
//!
//! The HTTP request emitter and the HTTP polling ingestor write the same arms, so this is the one
//! grammar of both. They differ in one clause: only an emitter bounds the body its arms read.
//!
//! Completion offers only what leads to a list the vocabulary accepts, so an arm's condition is
//! offered once `RESPONSE FORMAT` is written, and the `ANY` arm then only after an arm with one. A
//! clause written where it is not offered is still read, so that the refusal can name the arm and
//! say what is missing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{
    HTTP_BODY_CODE_CLAUSE, HTTP_BODY_CONDITION_CLAUSE, HTTP_MAX_RESPONSE_SIZE_CLAUSE,
    HttpBodyCondition, HttpJudgedBody, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseReader, HttpResponseRules, HttpStatusPattern, PayloadSizeLimit,
};

use super::{
    ParseError, kw, kw_phrase, kw_phrase2, kw_phrase3, payload_size_lit, string_lit, tok,
    unlabelled_kw,
};
use crate::lexer::{Identifier, Token};

type Grammar<'src, Output> = Boxed<'src, 'src, &'src [Token], Output, extra::Err<ParseError<'src>>>;

/// `[RESPONSE FORMAT <format> [MAX RESPONSE SIZE <bytes>]] ON RESPONSE <status>, … <outcome> … ON
/// RESPONSE ANY <outcome>`: every arm the statement `reader` describes writes, the arms that name
/// statuses first and the one that names `ANY` last, after the clauses that say how the arms read a
/// body, held to a complete list.
pub(crate) fn response_arms<'src>(reader: HttpResponseReader) -> Grammar<'src, HttpResponseRules> {
    let by_status = arms(Completion::Statuses);
    let by_body = judged_body(reader)
        .then(arms(Completion::Bodies))
        .map(|(body, rules)| HttpResponseRules {
            body: Some(body),
            ..rules
        });
    // A list that cannot judge every answer is reported through `validate`, rather than by failing
    // the list. An `ALTER` can also set error arms, which open with `ON` too: a failed list would be
    // read again as one of those, and its refusal lost behind an error about the class that has to
    // follow `ON` there.
    choice((by_body.boxed(), by_status))
        .validate(move |rules: HttpResponseRules, extra, emitter| {
            if let Err(report) = rules.validate(reader) {
                emitter.emit(Rich::custom(
                    extra.span(),
                    format!("invalid ON RESPONSE arms: {}", report.current_context()),
                ));
            }
            rules
        })
        .boxed()
}

/// `RESPONSE FORMAT <format>`, then the `MAX RESPONSE SIZE <bytes>` an emitter writes beside it.
fn judged_body<'src>(reader: HttpResponseReader) -> Grammar<'src, HttpJudgedBody> {
    let format = kw_phrase2(Identifier::Response, Identifier::Format).ignore_then(choice((
        kw(Identifier::Json).to(HttpResponseFormat::Json),
        kw(Identifier::Yaml).to(HttpResponseFormat::Yaml),
        kw(Identifier::Toml).to(HttpResponseFormat::Toml),
        kw(Identifier::Xml).to(HttpResponseFormat::Xml),
        kw(Identifier::Cbor).to(HttpResponseFormat::Cbor),
        kw(Identifier::Raw).to(HttpResponseFormat::Raw),
    )));
    let size = payload_size_lit(HTTP_MAX_RESPONSE_SIZE_CLAUSE);
    let max_size: Grammar<'src, Option<PayloadSizeLimit>> = match reader {
        HttpResponseReader::Emitter => {
            kw_phrase3(Identifier::Max, Identifier::Response, Identifier::Size)
                .ignore_then(size)
                .map(Some)
                .boxed()
        }
        // A poll's `MAX BODY SIZE` bounds its answers, so the clause is read only to be refused.
        HttpResponseReader::PollingIngestor => unlabelled_kw(Identifier::Max)
            .ignore_then(unlabelled_kw(Identifier::Response))
            .ignore_then(unlabelled_kw(Identifier::Size))
            .ignore_then(size)
            .or_not()
            .boxed(),
    };
    format
        .then(max_size)
        .map(|(format, max_size)| HttpJudgedBody { format, max_size })
        .boxed()
}

/// Which arms completion offers at the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Completion {
    /// Arms that judge by status alone, and `ANY`: the statement says nothing of reading a body.
    Statuses,
    /// Arms with and without a condition, but no `ANY` yet: the statement says how a body is read,
    /// and no arm so far reads one.
    Bodies,
    /// Arms with and without a condition, and `ANY`: an arm already reads a body.
    AnyArm,
}

/// The arms of one list, the arm that names `ANY` last.
///
/// Each arm opens with the same keywords, and an arm that names statuses is followed by another
/// arm, so the list ends exactly at the arm that names `ANY`.
fn arms<'src>(completion: Completion) -> Grammar<'src, HttpResponseRules> {
    let written = match completion {
        Completion::Statuses | Completion::AnyArm => {
            recursive(|later| following_arm(completion, later.clone().boxed(), later.boxed()))
                .boxed()
        }
        Completion::Bodies => {
            let after_condition = recursive(|later| {
                following_arm(Completion::AnyArm, later.clone().boxed(), later.boxed())
            })
            .boxed();
            recursive(|later| following_arm(Completion::Bodies, after_condition, later.boxed()))
                .boxed()
        }
    };
    // The arms are collected from the last one back, then put in written order.
    written
        .map(|mut rules: HttpResponseRules| {
            rules.arms.reverse();
            rules
        })
        .boxed()
}

/// `ON RESPONSE …`, the next arm of a list and the arms after it: those `after_condition` reads
/// where the arm tests the body, and those `after_statuses` reads where it does not.
fn following_arm<'src>(
    completion: Completion,
    after_condition: Grammar<'src, HttpResponseRules>,
    after_statuses: Grammar<'src, HttpResponseRules>,
) -> Grammar<'src, HttpResponseRules> {
    let any = match completion {
        Completion::Statuses | Completion::AnyArm => kw(Identifier::Any).boxed(),
        Completion::Bodies => unlabelled_kw(Identifier::Any).boxed(),
    };
    let last = any
        .ignore_then(outcome())
        .map(HttpResponseRules::every_status);
    let testing = tested_outcome(completion).then(after_condition);
    let naming = untested_outcome().then(after_statuses);
    let listed = status_patterns()
        .then(choice((testing.boxed(), naming.boxed())))
        .map(|(statuses, (judged, mut rules))| {
            let (condition, outcome) = judged;
            rules.arms.push(HttpResponseArm {
                statuses,
                condition,
                outcome,
            });
            rules
        });
    kw_phrase2(Identifier::On, Identifier::Response)
        .ignore_then(choice((last.boxed(), listed.boxed())))
        .boxed()
}

/// What an arm says after its statuses: its condition on the body, where it has one, and its
/// outcome.
type Judged = (Option<HttpBodyCondition>, HttpResponseOutcome);

/// `WHERE JAQ '<matcher>' <outcome> [CODE JAQ '<program>']`.
fn tested_outcome<'src>(completion: Completion) -> Grammar<'src, Judged> {
    let condition = match completion {
        Completion::Bodies | Completion::AnyArm => {
            kw_phrase2(Identifier::Where, Identifier::Jaq).boxed()
        }
        Completion::Statuses => unlabelled_kw(Identifier::Where)
            .ignore_then(unlabelled_kw(Identifier::Jaq))
            .boxed(),
    };
    let code = kw_phrase2(Identifier::Code, Identifier::Jaq)
        .ignore_then(string_lit().labelled("jaq_program"));
    // An `OK` answer is no error, so its code is read only to be refused.
    let unused_code = unlabelled_kw(Identifier::Code)
        .ignore_then(unlabelled_kw(Identifier::Jaq))
        .ignore_then(string_lit());
    let outcome = choice((
        kw(Identifier::Ok)
            .to(HttpResponseOutcome::Ok)
            .then(unused_code.or_not())
            .boxed(),
        error_outcome().then(code.or_not()).boxed(),
    ));
    condition
        .ignore_then(string_lit().labelled("jaq_matcher"))
        .then(outcome)
        .map(|(matcher, (outcome, code))| (Some(HttpBodyCondition { matcher, code }), outcome))
        .boxed()
}

/// `<outcome>`, of an arm whose statuses alone decide. Such an arm reads no body, so a code cannot
/// come from it.
fn untested_outcome<'src>() -> Grammar<'src, Judged> {
    let code = unlabelled_kw(Identifier::Code).try_map(|(), span| {
        Err::<(), _>(Rich::custom(
            span,
            format!(
                "{HTTP_BODY_CODE_CLAUSE} takes the code from the body the arm tests, so write \
                 {HTTP_BODY_CONDITION_CLAUSE} before the arm's outcome"
            ),
        ))
    });
    outcome()
        .then_ignore(code.or_not())
        .map(|outcome| (None, outcome))
        .boxed()
}

/// `<status>, …`: one or more statuses or hundreds.
fn status_patterns<'src>() -> Grammar<'src, Vec<HttpStatusPattern>> {
    status_pattern()
        .separated_by(tok(Token::Comma))
        .at_least(1)
        .collect::<Vec<_>>()
        .boxed()
}

/// `409` or `4xx`. A status is three digits and a hundred one digit followed by `xx`; the
/// vocabulary holds either to the statuses a service can answer with.
fn status_pattern<'src>() -> Grammar<'src, HttpStatusPattern> {
    let digits = select! { Token::NumberLiteral(value) => value };
    let hundred = digits
        .then_ignore(unlabelled_kw(Identifier::Xx))
        .try_map(|digit, span| match digit.parse::<u8>() {
            Ok(value) if digit.len() == 1 => Ok(HttpStatusPattern::Hundred(value)),
            Ok(_) | Err(_) => Err(Rich::custom(
                span,
                format!("invalid HTTP status '{digit}xx': a hundred is one digit"),
            )),
        });
    let status = digits.try_map(|digits, span| {
        let three_digits = digits.len() == 3 && digits.bytes().all(|byte| byte.is_ascii_digit());
        match digits.parse::<u16>() {
            Ok(status) if three_digits => Ok(HttpStatusPattern::Status(status)),
            Ok(_) | Err(_) => Err(Rich::custom(
                span,
                format!("invalid HTTP status '{digits}': a status is three digits"),
            )),
        }
    });
    choice((hundred, status)).labelled("http_status").boxed()
}

/// What an arm says its answers mean.
fn outcome<'src>() -> Grammar<'src, HttpResponseOutcome> {
    choice((
        kw(Identifier::Ok).to(HttpResponseOutcome::Ok).boxed(),
        error_outcome(),
    ))
    .boxed()
}

/// An outcome of an answer that did not do what the request asked.
fn error_outcome<'src>() -> Grammar<'src, HttpResponseOutcome> {
    choice((
        kw(Identifier::Retry).to(HttpResponseOutcome::Retry),
        kw(Identifier::Misconfigured).to(HttpResponseOutcome::Misconfigured),
        kw_phrase([
            Identifier::Refused,
            Identifier::As,
            Identifier::Destination,
            Identifier::Limit,
        ])
        .to(HttpResponseOutcome::RefusedAsDestinationLimit),
        kw(Identifier::Refused).to(HttpResponseOutcome::Refused),
    ))
    .boxed()
}

#[cfg(test)]
#[path = "http_responses_tests.rs"]
mod tests;
