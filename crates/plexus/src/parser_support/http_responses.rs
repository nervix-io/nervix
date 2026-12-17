//! The grammar of the `ON RESPONSE` arms an HTTP request's statement writes.
//!
//! Layer: language.
//! - **Owns.** An arm's statuses and outcome words and the list of arms, which ends with the one
//!   arm that names `ANY`.
//! - **Depends on.** Shared language tokens and the vocabulary's arm Models and their validation.
//! - **Must not know.** Which HTTP statement holds the arms, how a request is sent, or what the
//!   host does with an outcome.
//!
//! The HTTP request emitter and the HTTP polling ingestor write the same arms, so this is the one
//! grammar of both.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{
    HttpResponseArm, HttpResponseOutcome, HttpResponseRules, HttpResponseStatuses,
    HttpStatusPattern,
};

use super::{ParseError, kw, kw_phrase, kw_phrase2, tok, unlabelled_kw};
use crate::lexer::{Identifier, Token};

type Grammar<'src, Output> = Boxed<'src, 'src, &'src [Token], Output, extra::Err<ParseError<'src>>>;

/// `ON RESPONSE <status>, … <outcome> … ON RESPONSE ANY <outcome>`: every arm a statement writes,
/// the arms that name statuses first and the one that names `ANY` last, held to a complete list.
pub(crate) fn response_arms<'src>() -> Grammar<'src, HttpResponseRules> {
    // Each arm opens with the same keywords, and an arm that names statuses is followed by another
    // arm, so the list ends exactly at the arm that names `ANY`. The arms are collected from the
    // last one back, then put in written order.
    let arms_from_last = recursive(|later_arms| {
        let last = kw(Identifier::Any).ignore_then(outcome()).map(|outcome| {
            vec![HttpResponseArm {
                statuses: HttpResponseStatuses::Any,
                outcome,
            }]
        });
        let listed = status_patterns().then(outcome()).then(later_arms).map(
            |((patterns, outcome), mut arms_from_last): (_, Vec<_>)| {
                arms_from_last.push(HttpResponseArm {
                    statuses: HttpResponseStatuses::Listed(patterns),
                    outcome,
                });
                arms_from_last
            },
        );
        kw_phrase2(Identifier::On, Identifier::Response)
            .ignore_then(choice((last.boxed(), listed.boxed())))
            .boxed()
    });
    arms_from_last
        .try_map(|mut arms: Vec<HttpResponseArm>, span| {
            arms.reverse();
            let rules = HttpResponseRules { arms };
            match rules.validate() {
                Ok(()) => Ok(rules),
                Err(report) => Err(Rich::custom(
                    span,
                    format!("invalid ON RESPONSE arms: {}", report.current_context()),
                )),
            }
        })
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

/// What an arm says its statuses mean.
fn outcome<'src>() -> Grammar<'src, HttpResponseOutcome> {
    choice((
        kw(Identifier::Ok).to(HttpResponseOutcome::Ok),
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
