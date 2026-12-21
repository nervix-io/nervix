//! HTTP REQUEST emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The destination body and typed publication grammar of HTTP REQUEST emitters.
//! - **Depends on.** Shared emitter clauses and this connector's declared entity Models.
//! - **Must not know.** Connector drivers, execution planning or runtime publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the language boundary declared above")
)]

use super::*;

pub(super) fn mode<'src>()
-> impl Parser<'src, &'src [Token], HttpRequestPublishingMode, extra::Err<ParseError<'src>>> + Clone
{
    request_mode!(HttpRequestPublishingMode, HttpRequestEmitter)
}

fn definition<'src>()
-> impl Parser<'src, &'src [Token], HttpRequestEmitter, extra::Err<ParseError<'src>>> + Clone {
    client_ref()
        .then_ignore(kw(Identifier::Method))
        .then(string_lit())
        .then_ignore(kw(Identifier::Path))
        .then(string_lit())
        .then(request_headers().or_not())
        .then(response_arms(HttpResponseReader::Emitter))
        .then_ignore(kw(Identifier::Mode))
        .then(mode())
        .map(
            |(((((client, method), path), headers), responses), mode)| HttpRequestEmitter {
                client,
                method,
                path,
                headers: headers.unwrap_or_default(),
                responses,
                mode,
            },
        )
        .boxed()
}
pub(super) fn request_body<'src>(
    context: EmitterContext,
) -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<HttpRequestEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    let encoded = encoded_destination(context, definition());
    let absent = definition()
        .then_ignore(kw_phrase2(Identifier::Without, Identifier::Body))
        .then(entity_envelope::<HttpRequestEmitter>())
        .then(context.bodyless_construction().or_not())
        .map(
            |((destination, envelope), construction)| ParsedDestination {
                destination,
                body: EmitterBody::WithoutBody,
                envelope,
                construction,
                batch: None,
            },
        );
    choice((encoded, absent)).boxed()
}

/// `SET METHOD '<method>'`, `SET PATH '<path>'`, `SET HEADERS { … }`, `DROP HEADERS`,
/// `SET [RESPONSE FORMAT … MAX RESPONSE SIZE …] ON RESPONSE … ON RESPONSE ANY …` or
/// `SET MODE <mode>`: one part of an `HTTP REQUEST` body.
pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], HttpRequestEmitterChange, extra::Err<ParseError<'src>>> + Clone
{
    let method = kw(Identifier::Method)
        .ignore_then(string_lit())
        .map(HttpRequestEmitterChange::Method);
    let path = kw(Identifier::Path)
        .ignore_then(string_lit())
        .map(HttpRequestEmitterChange::Path);
    let headers = request_headers().map(HttpRequestEmitterChange::Headers);
    let publishing = kw(Identifier::Mode)
        .ignore_then(mode())
        .map(HttpRequestEmitterChange::Mode);
    let responses =
        response_arms(HttpResponseReader::Emitter).map(HttpRequestEmitterChange::Responses);
    let set =
        kw(Identifier::Set).ignore_then(choice((method, path, headers, responses, publishing)));
    let drop = kw(Identifier::Drop)
        .ignore_then(kw(Identifier::Headers))
        .to(HttpRequestEmitterChange::DropHeaders);
    choice((set, drop)).boxed()
}
