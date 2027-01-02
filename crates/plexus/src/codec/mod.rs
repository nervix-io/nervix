//! Codec grammar in the language layer.
//!
//! - **Owns.** The shared codec target schema, field encodings and composed family grammar.
//! - **Depends on.** Shared Plexus grammar primitives and codec vocabulary.
//! - **Must not know.** Registry validation, codec execution or transport state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns codec declaration grammar")
)]

mod jaq;
mod protobuf;
mod syslog;
mod wire;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    AlterCodec, CodecEncoding, CodecEncodingRule, CreateCodec, CreateStatement,
    DecimalFixedPointScale, DurationRounding, FixedPointScale, RequestedResourceVersion,
    SchemaName,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, field_ref, if_not_exists_clause,
        into_parse_error, kw, kw_phrase2, lex_input, schema_ref, suggest_from, tok,
    },
};

fn target_schema<'src>()
-> impl Parser<'src, &'src [Token], SchemaName, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::To)
        .ignore_then(kw(Identifier::Schema))
        .ignore_then(schema_ref())
}

/// The word after a coarse duration unit that rounds a value which is not a whole number of it.
fn duration_rounding<'src>()
-> impl Parser<'src, &'src [Token], Option<DurationRounding>, extra::Err<ParseError<'src>>> + Clone
{
    choice((
        kw(Identifier::Round).to(DurationRounding::Round),
        kw(Identifier::Ceil).to(DurationRounding::Ceil),
        kw(Identifier::Floor).to(DurationRounding::Floor),
    ))
    .or_not()
}

/// Nonnegative scale `n` in `FIXED POINT <n>`, validated against `0..=76`.
fn fixed_point_scale<'src>()
-> impl Parser<'src, &'src [Token], FixedPointScale, extra::Err<ParseError<'src>>> + Clone {
    select! { Token::NumberLiteral(raw) => raw }
        .labelled("fixed_point_scale")
        .validate(|raw: String, extra, emitter| {
            let refusal = match crate::parser_support::integer_literal::<u64>(&raw) {
                Ok(scale) => match FixedPointScale::new(scale) {
                    Ok(scale) => return scale,
                    Err(refusal) => refusal.to_string(),
                },
                Err(_) => format!(
                    "a fixed-point scale is a whole number from 0 to {}",
                    DecimalFixedPointScale::MAX_SCALE
                ),
            };
            emitter.emit(Rich::custom(
                extra.span(),
                format!("invalid FIXED POINT scale '{raw}': {refusal}"),
            ));
            FixedPointScale::ZERO
        })
        .boxed()
}

/// One encoding rule after `AS`. `ISO8601` and `NANOS` carry every duration exactly, so only the
/// coarser units take a rounding word. `FIXED POINT <n>` maps an integer wire representation to
/// an exact `DECIMAL<p, s>` divided by `10^n`.
pub(super) fn encoding<'src>()
-> impl Parser<'src, &'src [Token], CodecEncoding, extra::Err<ParseError<'src>>> + Clone {
    choice((
        kw(Identifier::Rfc3339).to(CodecEncoding::Rfc3339),
        kw(Identifier::Base64).to(CodecEncoding::Base64),
        kw(Identifier::Iso8601).to(CodecEncoding::Iso8601),
        kw(Identifier::Nanos).to(CodecEncoding::Nanos),
        kw(Identifier::Micros)
            .ignore_then(duration_rounding())
            .map(|rounding| CodecEncoding::Micros { rounding }),
        kw(Identifier::Millis)
            .ignore_then(duration_rounding())
            .map(|rounding| CodecEncoding::Millis { rounding }),
        kw(Identifier::Seconds)
            .ignore_then(duration_rounding())
            .map(|rounding| CodecEncoding::Seconds { rounding }),
        kw_phrase2(Identifier::Fixed, Identifier::Point)
            .ignore_then(fixed_point_scale())
            .map(|scale| CodecEncoding::FixedPoint { scale }),
    ))
}

fn encoding_rules<'src>()
-> impl Parser<'src, &'src [Token], Vec<CodecEncodingRule>, extra::Err<ParseError<'src>>> + Clone {
    let encoding_rule = field_ref()
        .then_ignore(kw(Identifier::As))
        .then(encoding())
        .map(|(field, encoding)| CodecEncodingRule { field, encoding })
        .boxed();
    kw(Identifier::Encode)
        .ignore_then(
            encoding_rule
                .separated_by(tok(Token::Comma))
                .allow_trailing()
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .or_not()
        .map(Option::unwrap_or_default)
        .boxed()
}

pub fn create_codec_parser<'src>() -> impl Parser<
    'src,
    &'src [Token],
    CreateStatement<CreateCodec<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then(
                choice((
                    wire::create(),
                    protobuf::create(),
                    jaq::create(),
                    syslog::create(),
                ))
                .boxed(),
            )
            .map(|(if_not_exists, codec)| CreateStatement::new(codec, if_not_exists))
            .boxed()
    })
}

pub fn parse_create_codec_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateCodec<RequestedResourceVersion>>, Vec<ParseError<'_>>> {
    let out = create_codec_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_codec(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateCodec<RequestedResourceVersion>>, ParseFromSourceError>
{
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_codec_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_codec(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_codec_parser())
}

pub fn alter_codec_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterCodec, extra::Err<ParseError<'src>>> + Clone {
    wire::alter()
}

pub fn parse_alter_codec_tokens(tokens: &[Token]) -> Result<AlterCodec, Vec<ParseError<'_>>> {
    let out = alter_codec_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_codec(input: &str) -> error_stack::Result<AlterCodec, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_codec_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_alter_codec(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_codec_parser())
}

#[cfg(test)]
mod tests;
