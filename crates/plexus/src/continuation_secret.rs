//! The administrative statement that replaces the cluster's continuation secret.
//!
//! Layer: language.
//! - **Owns.** The composed `ROTATE CONTINUATION SECRET` head and its completion expectations.
//! - **Depends on.** Shared tokens and the semantic rotation Model.
//! - **Must not know.** Consensus, cryptography, continuations or how a read is sealed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::RotateContinuationSecret;

use crate::{
    lexer::{Identifier, Token},
    parser_support::{ParseError, kw_phrase, tok},
};

pub fn rotate_continuation_secret_parser<'src>()
-> impl Parser<'src, &'src [Token], RotateContinuationSecret, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase([
        Identifier::Rotate,
        Identifier::Continuation,
        Identifier::Secret,
    ])
    .to(RotateContinuationSecret)
    .then_ignore(tok(Token::Semicolon).or_not())
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{RotateContinuationSecret, Statement};

    #[test]
    fn the_rotation_parses_case_insensitively_and_formats_canonically() {
        for source in [
            "ROTATE CONTINUATION SECRET;",
            "rotate continuation secret;",
            "Rotate Continuation Secret",
        ] {
            let parsed =
                crate::statement::parse_statement(source).assured("current command parses");
            assert_eq!(
                parsed,
                Statement::RotateContinuationSecret(RotateContinuationSecret)
            );
            let formatted = parsed
                .to_canonical_plexus()
                .assured("semantic command formats");
            assert_eq!(formatted, "ROTATE CONTINUATION SECRET;");
            assert_eq!(
                crate::statement::parse_statement(&formatted).assured("canonical command parses"),
                parsed
            );
        }
    }

    #[test]
    fn an_incomplete_or_extended_head_is_refused() {
        for source in [
            "ROTATE CONTINUATION;",
            "ROTATE SECRET;",
            "ROTATE CONTINUATION KEY;",
            "ROTATE CONTINUATION SECRET NOW;",
            "ROTATE CLUSTER CONTINUATION SECRET;",
            "ROTATE LICENSE CONTINUATION SECRET;",
        ] {
            assert!(
                crate::statement::parse_statement(source).is_err(),
                "{source}"
            );
        }
    }

    #[cfg(feature = "client")]
    #[test]
    fn completion_offers_the_composed_head_word_by_word() {
        use crate::client_statement::{CompletionExpectation, suggest_client_expectations};
        for (prefix, labels) in [
            ("ROTATE ", &["LICENSE", "CONTINUATION"][..]),
            ("ROTATE CONTINUATION ", &["SECRET"][..]),
            (
                "R",
                &["ROTATE LICENSE CLUSTER KEY", "ROTATE CONTINUATION SECRET"][..],
            ),
        ] {
            let suggestions = suggest_client_expectations(prefix, prefix.len());
            for label in labels {
                assert!(
                    suggestions.contains(&CompletionExpectation::Literal((*label).to_owned())),
                    "{prefix}: {suggestions:?}"
                );
            }
        }
        let after_head = suggest_client_expectations(
            "ROTATE CONTINUATION SECRET ",
            "ROTATE CONTINUATION SECRET ".len(),
        );
        assert!(
            !after_head
                .iter()
                .any(|expectation| matches!(expectation, CompletionExpectation::Literal(label) if label == "SECRET" || label == "KEY")),
            "the complete head offers no further head word: {after_head:?}"
        );
    }
}
