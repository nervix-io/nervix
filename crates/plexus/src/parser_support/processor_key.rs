//! The key a processor constructs of a named schema.
//!
//! Layer: language.
//! - **Owns.** The grammar of a key's schema and construction, shared by every processor that
//!   names one.
//! - **Depends on.** Shared language tokens, the shared schema reference parser and the prefix
//!   reader of route constructions.
//! - **Must not know.** Which processor names the key, schema fields or key compilation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use chumsky::prelude::*;

use super::{ParseError, alter_list_separator, boxed_choice, embedded, kw, schema_ref, tok};
use crate::{
    lexer::Token,
    semantic_program::{RouteClause, read_processor_key_prefix},
};

/// A processor key names an internal schema and writes INHERIT, SET, or both.
pub(crate) fn processor_key<'src>(
    inside_alter: bool,
) -> impl Parser<'src, &'src [Token], nervix_models::ProcessorKey, extra::Err<ParseError<'src>>> + Clone
{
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
    schema_ref()
        .then(boxed_choice!(
            clause(RouteClause::Inherit),
            clause(RouteClause::Set)
        ))
        .map(|(schema, construction)| nervix_models::ProcessorKey {
            schema,
            inherit: construction.inherit,
            assignments: construction.assignments,
        })
        .boxed()
}
