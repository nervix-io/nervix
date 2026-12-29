//! BIGQUERY emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and typed publication grammar of BIGQUERY emitters.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) fn mode<'src>()
-> impl Parser<'src, &'src [Token], BigQueryTablePublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(BigQueryTablePublishingMode, BigQueryTableEmitter)
}

pub(super) fn table_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<BigQueryTableEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        client_ref()
            .then_ignore(kw(Identifier::Table))
            .then(external_name::<BigQueryTableName>())
            .then_ignore(kw(Identifier::Mode))
            .then(mode())
            .then_ignore(kw(Identifier::Values))
            .then(value_mappings())
            .map(|(((client, table), mode), values)| BigQueryTableEmitter {
                client,
                table,
                mode,
                values,
            }),
    )
}

/// `SET TABLE '<name>'` or `SET MODE <mode>`: one part of a `BIGQUERY TABLE` body.
pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], BigQueryTableEmitterChange, extra::Err<ParseError<'src>>> + Clone
{
    let locator = kw(Identifier::Table)
        .ignore_then(external_name::<BigQueryTableName>())
        .map(BigQueryTableEmitterChange::Table);
    let publishing = kw(Identifier::Mode)
        .ignore_then(mode())
        .map(BigQueryTableEmitterChange::Mode);
    kw(Identifier::Set)
        .ignore_then(choice((locator, publishing)))
        .boxed()
}
