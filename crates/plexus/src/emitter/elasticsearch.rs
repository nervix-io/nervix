//! ELASTICSEARCH emitter grammar in Plexus.
//!
//! Layer: language.
//! - **Owns.** Provisioned Elasticsearch destinations, document identity clauses and their changes.
//! - **Depends on.** Shared emitter clauses and the Elasticsearch Models.
//! - **Must not know.** Elasticsearch's HTTP requests, mappings or acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "parses Elasticsearch emitters")
)]

use super::*;

fn index_name<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchIndexName, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Index).ignore_then(external_name::<ElasticsearchIndexName>())
}

fn data_stream_name<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchDataStreamName, extra::Err<ParseError<'src>>> + Clone
{
    kw_phrase2(Identifier::Data, Identifier::Stream)
        .ignore_then(external_name::<ElasticsearchDataStreamName>())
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

fn data_stream_mode<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchDataStreamPublishingMode, extra::Err<ParseError<'src>>>
+ Clone {
    request_mode!(
        ElasticsearchDataStreamPublishingMode,
        ElasticsearchDataStreamEmitter
    )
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

pub(super) fn data_stream_body<'src>() -> impl Parser<
    'src,
    &'src [Token],
    ParsedDestination<ElasticsearchDataStreamEmitter>,
    extra::Err<ParseError<'src>>,
> + Clone {
    values_destination(
        client_ref()
            .then(data_stream_name().then_ignore(kw(Identifier::Provisioned)))
            .then(document_id().or_not())
            .then_ignore(kw(Identifier::Mode))
            .then(data_stream_mode())
            .then_ignore(kw(Identifier::Values))
            .then(value_mappings())
            .map(|((((client, stream), document_id), mode), values)| {
                ElasticsearchDataStreamEmitter {
                    client,
                    stream,
                    document_id,
                    mode,
                    values,
                }
            }),
    )
}

pub(super) fn data_stream_change<'src>()
-> impl Parser<'src, &'src [Token], ElasticsearchDataStreamEmitterChange, extra::Err<ParseError<'src>>>
+ Clone {
    let set = kw(Identifier::Set).ignore_then(choice((
        data_stream_name().map(ElasticsearchDataStreamEmitterChange::DataStream),
        document_id().map(ElasticsearchDataStreamEmitterChange::DocumentId),
        kw(Identifier::Mode)
            .ignore_then(data_stream_mode())
            .map(ElasticsearchDataStreamEmitterChange::Mode),
    )));
    let drop_id = kw_phrase3(Identifier::Drop, Identifier::Document, Identifier::Id)
        .to(ElasticsearchDataStreamEmitterChange::DropDocumentId);
    choice((set, drop_id)).boxed()
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the public stream emitter grammar")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{ElasticsearchEmitter, EmitterEntity, Model};

    use crate::{
        conformance_support::{assert_reads_back_canonically, created_model, refused},
        statement::parse_statement,
    };

    const STREAM: &str = "CREATE ELASTICSEARCH DATA STREAM EMITTER archive FROM readings TO \
                          writer DATA STREAM 'série-events' PROVISIONED DOCUMENT ID input.id MODE \
                          ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT FAIL VALUES { \
                          '@timestamp' = input.observed_at, 'value' = input.value } BATCH MAX \
                          MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;";

    #[test]
    fn the_quoted_stream_and_its_changes_round_trip() {
        let declaration = parse_statement(STREAM).assured("the data stream declaration parses");
        assert_reads_back_canonically(&declaration);
        let Some(Model::Emitter(emitter)) = created_model(STREAM) else {
            panic!("the declaration creates an emitter");
        };
        let EmitterEntity::Elasticsearch(ElasticsearchEmitter::DataStream(stream)) =
            *emitter.connector
        else {
            panic!("the declaration identifies a data stream");
        };
        assert_eq!(stream.stream.as_str(), "série-events");
        assert_eq!(stream.values[0].column, "@timestamp");
        assert!(stream.document_id.is_some());
        for operation in [
            "SET DATA STREAM 'next-events'",
            "SET DOCUMENT ID input.another_id",
            "DROP DOCUMENT ID",
            "SET MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND",
        ] {
            let text = format!("ALTER ELASTICSEARCH DATA STREAM EMITTER archive {operation};");
            let statement = parse_statement(&text).assured("the stream alteration parses");
            assert_reads_back_canonically(&statement);
        }
    }

    #[test]
    fn a_stream_declaration_requires_its_exact_provisioned_locator() {
        for alternative in [
            "INDEX 'série-events' PROVISIONED",
            "DATA STREAM 'série-events'",
            "DATA STREAM 'série-*' PROVISIONED",
            "DATA STREAM 'first,second' PROVISIONED",
            "DATA STREAM 'Uppercase' PROVISIONED",
        ] {
            let text = STREAM.replace("DATA STREAM 'série-events' PROVISIONED", alternative);
            assert!(refused(&text), "{text}");
        }
        assert!(refused(
            "ALTER ELASTICSEARCH DATA STREAM EMITTER archive SET INDEX 'next-events';"
        ));
    }
}
