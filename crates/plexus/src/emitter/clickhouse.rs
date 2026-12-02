//! CLICKHOUSE emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and typed publication grammar of CLICKHOUSE emitters.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) fn mode<'src>()
-> impl Parser<'src, &'src [Token], ClickHouseTablePublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(ClickHouseTablePublishingMode, ClickHouseTableEmitter)
}
pub(super) fn table_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<ClickHouseTableEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        client_ref()
            .then_ignore(kw(Identifier::Table))
            .then(external_name::<ClickHouseTableName>())
            .then_ignore(kw(Identifier::Mode))
            .then(mode())
            .then_ignore(kw(Identifier::Values))
            .then(clickhouse_values())
            .map(|(((client, table), mode), values)| ClickHouseTableEmitter {
                client,
                table,
                mode,
                values,
            }),
    )
}

/// `SET TABLE '<name>'` or `SET MODE <mode>`: one part of a `CLICKHOUSE TABLE` body.
pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], ClickHouseTableEmitterChange, extra::Err<ParseError<'src>>> + Clone
{
    let locator = kw(Identifier::Table)
        .ignore_then(external_name::<ClickHouseTableName>())
        .map(ClickHouseTableEmitterChange::Table);
    let publishing = kw(Identifier::Mode)
        .ignore_then(mode())
        .map(ClickHouseTableEmitterChange::Mode);
    kw(Identifier::Set)
        .ignore_then(choice((locator, publishing)))
        .boxed()
}
