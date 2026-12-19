//! Where the side of a correlator key being written reads its record from, for semantic
//! completion.
//!
//! Layer: language.
//! - **Owns.** Finding, in a `CREATE CORRELATOR` prefix, the key schema and the side whose
//!   construction the cursor is in, with that side's first relay.
//! - **Depends on.** The correlator and shared construction grammar, tokens and the vocabulary.
//! - **Must not know.** Registries, sessions or how a key is validated or executed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{CorrelatorSide, SemanticReference};

use crate::{
    lexer::{Identifier, Token, Word},
    parser_support::{
        KeyCompletion, correlator_name, if_not_exists_clause, kw, relay_ref, schema_ref, tok,
    },
    semantic_program::{RouteClause, read_processor_key_prefix},
};

/// Whether `token` is the keyword `expected`.
fn keyword(token: &Token, expected: Identifier) -> bool {
    matches!(token, Token::Word(Word::KnownWord { iden, .. }) if *iden == expected)
}

/// The clause a side's construction opens with, when `token` opens one.
fn opening_clause(token: &Token) -> Option<RouteClause> {
    if keyword(token, Identifier::Inherit) {
        Some(RouteClause::Inherit)
    } else if keyword(token, Identifier::Set) {
        Some(RouteClause::Set)
    } else {
        None
    }
}

/// The first relay a side reads, `RIGHT FROM`'s first relay for the right side.
fn first_relay(tokens: &[Token], side: CorrelatorSide) -> Option<SemanticReference> {
    let relay = match side {
        CorrelatorSide::Left => kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .ignore_then(kw(Identifier::Correlator))
            .ignore_then(correlator_name())
            .ignore_then(kw(Identifier::Left))
            .ignore_then(kw(Identifier::From))
            .ignore_then(relay_ref())
            .lazy()
            .parse(tokens)
            .into_output()?,
        CorrelatorSide::Right => {
            // `right(` and `right.` are a call and a scope, so `RIGHT FROM` only opens the right
            // inputs.
            let start = tokens.windows(2).position(|window| {
                keyword(&window[0], Identifier::Right) && keyword(&window[1], Identifier::From)
            })?;
            let relay = tokens.get(start.checked_add(2)?)?;
            relay_ref()
                .then_ignore(end())
                .parse(std::slice::from_ref(relay))
                .into_output()?
        }
    };
    Some(SemanticReference::RelayField(relay))
}

/// Whether the construction that starts at the front of `clauses` still runs at their end, so a
/// position written there belongs to it.
fn runs_to_the_end(clauses: &[Token]) -> bool {
    let Some((first, tail)) = clauses.split_first() else {
        return true;
    };
    let Some(first) = opening_clause(first) else {
        return false;
    };
    match read_processor_key_prefix(tail, first, tok(Token::Comma)) {
        Ok(prefix) => prefix.length >= tail.len(),
        // A construction the cursor has not finished yet has no complete prefix to stop at.
        Err(_) => true,
    }
}

/// The key schema, the side and the side's first relay of the correlator key construction that
/// `tokens`, a statement prefix, end inside of.
pub(crate) fn key_completion(tokens: &[Token]) -> Option<KeyCompletion> {
    let first = tokens.first()?;
    if !keyword(first, Identifier::Create) {
        return None;
    }
    let start = tokens.windows(3).rposition(|window| {
        keyword(&window[0], Identifier::Correlate)
            && keyword(&window[1], Identifier::By)
            && keyword(&window[2], Identifier::Schema)
    })?;
    let (schema, body) = tokens.get(start.checked_add(3)?..)?.split_first()?;
    let schema = schema_ref()
        .then_ignore(end())
        .parse(std::slice::from_ref(schema))
        .into_output()?;
    let (side_keyword, left_clauses) = body.split_first()?;
    if !keyword(side_keyword, Identifier::Left) {
        return None;
    }
    // A `RIGHT` that opens a construction begins the right side; any other `RIGHT` is a field, a
    // call or a scope of the left side.
    let right_start = left_clauses.windows(2).position(|window| {
        keyword(&window[0], Identifier::Right) && opening_clause(&window[1]).is_some()
    });
    let (side, clauses) = match right_start {
        Some(right_start) => (
            CorrelatorSide::Right,
            left_clauses.get(right_start.checked_add(1)?..)?,
        ),
        None => (CorrelatorSide::Left, left_clauses),
    };
    if !runs_to_the_end(clauses) {
        return None;
    }
    let scope = match side {
        CorrelatorSide::Left => Identifier::Left,
        CorrelatorSide::Right => Identifier::Right,
    };
    Some(KeyCompletion {
        schema,
        input: first_relay(tokens, side)?,
        scope,
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks completion positions of correlator key sides"
    )
)]
mod tests {
    use super::*;
    use crate::lexer::lex;

    fn completion(source: &str) -> Option<KeyCompletion> {
        let tokens = lex(source)
            .expect("the prefix lexes")
            .into_iter()
            .map(|token| token.token)
            .collect::<Vec<_>>();
        key_completion(&tokens)
    }

    const HEAD: &str = "CREATE CORRELATOR settle LEFT FROM orders, archived RIGHT FROM payments \
                        CORRELATE BY SCHEMA order_key ";

    fn relay(name: &str) -> SemanticReference {
        SemanticReference::RelayField(nervix_models::RelayName::parse(name).expect("relay name"))
    }

    #[test]
    fn each_side_completes_from_its_own_first_relay_and_scope() {
        let left = completion(&format!("{HEAD}LEFT SET order_id = lower(left."))
            .expect("the left construction is open");
        assert_eq!(left.schema.as_str(), "order_key");
        assert_eq!(left.input, relay("orders"));
        assert_eq!(left.scope, Identifier::Left);

        let right = completion(&format!(
            "{HEAD}LEFT INHERIT tenant SET order_id = right(left.order_id, 3) RIGHT SET order_id \
             = "
        ))
        .expect("the right construction is open");
        assert_eq!(right.input, relay("payments"));
        assert_eq!(right.scope, Identifier::Right);
    }

    #[test]
    fn a_position_after_the_key_or_outside_a_correlator_is_none() {
        assert!(
            completion(&format!(
                "{HEAD}LEFT INHERIT tenant RIGHT INHERIT tenant MATCH EARLIEST MAX TIME 1m ON \
                 CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED TO paid SET id = "
            ))
            .is_none()
        );
        assert!(completion(HEAD).is_none());
        assert!(
            completion(
                "CREATE DEDUPLICATOR unique FROM orders DEDUPLICATE ON SCHEMA order_key SET "
            )
            .is_none()
        );
    }
}
