//! ELASTICSEARCH emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** The provisioned index destination, its document identity clause and their changes.
//! - **Depends on.** Shared emitter clauses and the Elasticsearch Models.
//! - **Must not know.** Elasticsearch's HTTP requests, mappings or acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "parses Elasticsearch index emitters")
)]

use super::*;

fn index_name<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchIndexName, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Index).ignore_then(external_name::<ElasticsearchIndexName>())
}

fn document_id<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchDocumentId, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Document, Identifier::Id)
        .ignore_then(embedded_expression("elasticsearch_document_id"))
        .map(ElasticsearchDocumentId::new)
}

fn mode<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchIndexPublishingMode, extra::Err<ParseError<'src>>>
+ Clone {
    request_mode!(ElasticsearchIndexPublishingMode, ElasticsearchIndexEmitter)
}

pub(super) fn index_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<ElasticsearchIndexEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        client_ref()
            .then(index_name().then_ignore(kw(Identifier::Provisioned)))
            .then(document_id().or_not())
            .then_ignore(kw(Identifier::Mode))
            .then(mode())
            .then_ignore(kw(Identifier::Values))
            .then(value_mappings())
            .map(
                |((((client, index), document_id), mode), values)| ElasticsearchIndexEmitter {
                    client,
                    index,
                    document_id,
                    mode,
                    values,
                },
            ),
    )
}

pub(super) fn change<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchIndexEmitterChange, extra::Err<ParseError<'src>>>
+ Clone {
    let set = kw(Identifier::Set).ignore_then(choice((
        index_name().map(ElasticsearchIndexEmitterChange::Index),
        document_id().map(ElasticsearchIndexEmitterChange::DocumentId),
        kw(Identifier::Mode)
            .ignore_then(mode())
            .map(ElasticsearchIndexEmitterChange::Mode),
    )));
    let drop_id = kw_phrase3(Identifier::Drop, Identifier::Document, Identifier::Id)
        .to(ElasticsearchIndexEmitterChange::DropDocumentId);
    choice((set, drop_id)).boxed()
}
