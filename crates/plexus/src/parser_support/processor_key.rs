//! The key a processor constructs of a named schema.
//!
//! Layer: language.
//! - **Owns.** The grammar of a key's schema and construction, shared by every processor that
//!   names one, and what semantic completion needs to know of a key being written.
//! - **Depends on.** Shared language tokens, the shared schema reference parser and the prefix
//!   reader of route constructions.
//! - **Must not know.** Which processor names the key, schema fields or key compilation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;
use nervix_models::{KeyConstruction, ProcessorKey, SchemaName, SemanticReference};

use super::{ParseError, alter_list_separator, boxed_choice, embedded, kw, schema_ref, tok};
use crate::{
    lexer::{Identifier, Token},
    semantic_program::{RouteClause, read_processor_key_prefix},
};

/// A processor key names an internal schema and writes INHERIT, SET, or both.
pub(crate) fn processor_key<'src>(
    inside_alter: bool,
) -> impl Parser<'src, &'src [Token], ProcessorKey, extra::Err<ParseError<'src>>> + Clone {
    schema_ref()
        .then(key_construction(inside_alter))
        .map(|(schema, construction)| ProcessorKey {
            schema,
            inherit: construction.inherit,
            assignments: construction.assignments,
        })
        .boxed()
}

/// What a key construction writes after its schema or its side: INHERIT, SET, or both, in that
/// order. A list it holds goes on past a comma only where the statement's list separator does.
pub(crate) fn key_construction<'src>(
    inside_alter: bool,
) -> impl Parser<'src, &'src [Token], KeyConstruction, extra::Err<ParseError<'src>>> + Clone {
    let separator = if inside_alter {
        alter_list_separator().boxed()
    } else {
        tok(Token::Comma).boxed()
    };
    let clause = |first: RouteClause| {
        let separator = separator.clone();
        kw(first.keyword()).ignore_then(embedded(first.body_label(), move |tokens| {
            read_processor_key_prefix(tokens, first, separator.clone())
        }))
    };
    boxed_choice!(clause(RouteClause::Inherit), clause(RouteClause::Set))
        .map(|construction| KeyConstruction {
            inherit: construction.inherit,
            assignments: construction.assignments,
        })
        .boxed()
}

/// What the key construction at a completion cursor reads: the schema whose fields it constructs,
/// the record its reads name and the scope that names that record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProcessorKeyCompletion {
    pub(crate) schema: SchemaName,
    /// A deduplicator's or reorderer's input relay, or the first relay of a correlator side.
    pub(crate) input: SemanticReference,
    /// `INPUT` for a deduplicator or a reorderer, `LEFT` or `RIGHT` for a correlator side.
    pub(crate) scope: Identifier,
}

/// The key construction the cursor is inside, when `body`, the tokens after a statement's head,
/// writes `phrase` and the schema it introduces, and the shared construction parser has not ended
/// the key yet: the clauses after `MAX TIME` or the next `ALTER` operation use their own completion
/// scope.
pub(crate) fn processor_key_completion(
    body: &[Token],
    phrase: &[Identifier],
    inside_alter: bool,
    input: SemanticReference,
) -> Option<ProcessorKeyCompletion> {
    let start = last_phrase(body, phrase)?;
    let (schema, clauses) = body
        .get(start.checked_add(phrase.len())?..)?
        .split_first()?;
    let schema = schema_ref()
        .then_ignore(end())
        .parse(std::slice::from_ref(schema))
        .into_output()?;
    if let Some((first, tail)) = clauses.split_first() {
        let first = if first.is_keyword(Identifier::Inherit) {
            RouteClause::Inherit
        } else if first.is_keyword(Identifier::Set) {
            RouteClause::Set
        } else {
            return None;
        };
        let separator = if inside_alter {
            alter_list_separator().boxed()
        } else {
            tok(Token::Comma).boxed()
        };
        if let Ok(prefix) = read_processor_key_prefix(tail, first, separator)
            && prefix.length < tail.len()
        {
            return None;
        }
    }
    Some(ProcessorKeyCompletion {
        schema,
        input,
        scope: Identifier::Input,
    })
}

/// Where the last occurrence of the keywords of `phrase` starts in `body`.
fn last_phrase(body: &[Token], phrase: &[Identifier]) -> Option<usize> {
    let mut found = None;
    for (start, window) in body.windows(phrase.len()).enumerate() {
        let mut matches = true;
        for (token, expected) in window.iter().zip(phrase) {
            if !token.is_keyword(*expected) {
                matches = false;
                break;
            }
        }
        if matches {
            found = Some(start);
        }
    }
    found
}
