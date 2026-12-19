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
    nervix::layer(language, reason = "owns the processor key grammar declared above")
)]

use chumsky::prelude::*;
use nervix_models::{KeyConstruction, ProcessorKey, SchemaName, SemanticReference};

use super::{ParseError, alter_list_separator, boxed_choice, embedded, kw, schema_ref, tok};
use crate::{
    lexer::{Identifier, Token},
    semantic_program::{RouteClause, read_processor_key_prefix},
};

/// Where a processor key construction being written reads its record from, for semantic
/// completion: the key schema its targets name, the record its reads name and the scope that names
/// that record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyCompletion {
    pub(crate) schema: SchemaName,
    /// A deduplicator's input relay, or the first relay of a correlator side.
    pub(crate) input: SemanticReference,
    /// `INPUT` for a deduplicator, `LEFT` or `RIGHT` for a correlator side.
    pub(crate) scope: Identifier,
}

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
