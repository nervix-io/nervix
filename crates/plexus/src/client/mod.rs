//! Connector-specific client definitions in Plexus.
//!
//! Layer: language.
//! - **Owns.** Composed connector/client heads and their typed configuration, mount and pool clauses.
//! - **Depends on.** Shared language tokens, parser primitives and client vocabulary Models.
//! - **Must not know.** Registry validation, connector drivers or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns the client definition grammar declared above")
)]

use std::num::NonZeroU32;

use chumsky::{Boxed, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AlterClient, AlterClientOperation, ClientConfig, ClientConfigBlock, ClientConfigEntry,
    ClientConfigKeyWrittenForm, ClientConfigNamespace, ClientConfigSchema, ClientConfigSchemaError,
    ClientDeclaration, ClientName, ClientPoolBounds, ClientResourceMount, ConnectorKind,
    CreateClientAzureBlob, CreateClientBigQuery, CreateClientClickHouse, CreateClientElasticsearch,
    CreateClientGcs, CreateClientHttp, CreateClientIcebergRest, CreateClientKafka,
    CreateClientMongoDb, CreateClientMqtt, CreateClientMySql, CreateClientNats, CreateClientOtel,
    CreateClientPostgres, CreateClientPrometheus, CreateClientPulsar, CreateClientRabbitMq,
    CreateClientRedis, CreateClientS3, CreateClientSentry, CreateClientSnowflake, CreateClientSqs,
    CreateClientSyslog, CreateClientWebsockets, CreateClientZeroMq, CreateStatement, Model,
    RequestedResourceVersion,
};
use strum::IntoEnumIterator as _;

use crate::{
    lexer::{Identifier, Token, Word},
    parser_support::{
        LexedInput, ParseError, boxed_choice, client_name, client_ref, exact_lower_kw,
        if_not_exists_clause, into_parse_error, kw, kw_phrase2, kw_phrase3, lex_input,
        nonzero_u32_value, resource_ref, resource_version_clause, signaling_protocol_clause,
        string_lit, suggest_from, tok, u32_value, unlabelled_kw, word_raw,
    },
    schema::ParseFromSourceError,
};

fn scalar_value<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    choice((
        string_lit(),
        select! { Token::NumberLiteral(v) => v },
        word_raw(),
    ))
}

fn declared_client_key_identifier(name: &'static str) -> Identifier {
    name.parse::<Identifier>()
        .assured("every declared unquoted client key belongs to the shared token definition")
}

fn block_key_names(schema: ClientConfigSchema, block: ClientConfigBlock) -> String {
    let names: Vec<String> = schema
        .keys()
        .iter()
        .filter(|key| key.block == block)
        .map(|key| match key.written_form() {
            ClientConfigKeyWrittenForm::Keyword => key.name.to_string(),
            ClientConfigKeyWrittenForm::Quoted => format!("'{}'", key.name),
        })
        .collect();
    names.join(", ")
}

fn wrong_case_key_error(
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    raw: &str,
) -> Option<String> {
    let lower = raw.to_ascii_lowercase();
    if lower == raw {
        return None;
    }
    let declared = schema.key(&lower)?;
    if declared.written_form() != ClientConfigKeyWrittenForm::Keyword {
        return None;
    }
    if declared.block == block {
        let names = block_key_names(schema, block);
        Some(format!(
            "client config key '{raw}' must be written in lower case as '{}' (expected one of: \
             {names})",
            declared.name
        ))
    } else {
        Some(format!(
            "client config key '{raw}' must be written in lower case as '{}' and belongs in {}, \
             found in {block}",
            declared.name, declared.block
        ))
    }
}

fn allowed_quoted_forms(schema: ClientConfigSchema, block: ClientConfigBlock) -> Vec<String> {
    let mut forms = Vec::new();
    for key in schema.keys() {
        if key.block == block && key.written_form() == ClientConfigKeyWrittenForm::Quoted {
            forms.push(format!("'{}'", key.name));
        }
    }
    if block == ClientConfigBlock::Global
        && let Some(prefix) = schema.secret_key_prefix()
    {
        forms.push(format!("'{prefix}<name>'"));
    }
    if block != ClientConfigBlock::Query {
        for namespace in schema.namespaces() {
            match namespace {
                ClientConfigNamespace::All => forms.push("quoted driver properties".to_string()),
                ClientConfigNamespace::Prefix(prefix) => forms.push(format!("'{prefix}*'")),
            }
        }
    }
    forms
}

fn disallowed_quoted_key_error(
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    key: &str,
) -> String {
    if let Some(declared) = schema.key(key) {
        return match declared.written_form() {
            ClientConfigKeyWrittenForm::Keyword if declared.block == block => {
                format!("client config key '{key}' is written without quotes: write `{key} = ...`")
            }
            ClientConfigKeyWrittenForm::Keyword => format!(
                "client config key '{key}' belongs in {}, found in {block}, and is written \
                 without quotes",
                declared.block
            ),
            ClientConfigKeyWrittenForm::Quoted => ClientConfigSchemaError::WrongBlock {
                key: key.to_string(),
                expected: declared.block,
                found: block,
            }
            .to_string(),
        };
    }
    if schema.is_declared_secret_key(key) {
        return ClientConfigSchemaError::WrongBlock {
            key: key.to_string(),
            expected: ClientConfigBlock::Global,
            found: block,
        }
        .to_string();
    }
    let lower = key.to_ascii_lowercase();
    if lower != key
        && let Some(declared) = schema.key(&lower)
        && declared.written_form() == ClientConfigKeyWrittenForm::Keyword
    {
        return format!(
            "client config key '{key}' is written without quotes in lower case: write `{} = ...`",
            declared.name
        );
    }
    let allowed = allowed_quoted_forms(schema, block);
    if allowed.is_empty() {
        let names = block_key_names(schema, block);
        if names.is_empty() {
            format!("unknown client config key '{key}'; quoted keys are not accepted here")
        } else {
            format!(
                "unknown client config key '{key}'; quoted keys are not accepted here — write a \
                 declared setting name without quotes: {names}"
            )
        }
    } else {
        format!(
            "unknown client config key '{key}'; quoted keys are not accepted here — allowed \
             quoted keys in {block}: {}",
            allowed.join(", ")
        )
    }
}

fn unknown_unquoted_key_error(
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    raw: &str,
) -> String {
    let names = block_key_names(schema, block);
    if names.is_empty() {
        format!("unknown client config key '{raw}'; no keys are declared in {block}")
    } else {
        format!("unknown client config key '{raw}'; expected one of: {names}")
    }
}

fn refusal_at_peek(
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    entries: &[ClientConfigEntry],
    peek: Option<&Token>,
) -> Option<(Token, String)> {
    match peek? {
        Token::Word(Word::KnownWord { iden, raw }) => {
            let token = Token::Word(Word::KnownWord {
                iden: *iden,
                raw: raw.clone(),
            });
            if entries.iter().any(|entry| entry.key == *raw)
                && schema.key(raw).is_some_and(|key| {
                    key.block == block && key.written_form() == ClientConfigKeyWrittenForm::Keyword
                })
            {
                let duplicate = ClientConfigSchemaError::DuplicateKey { key: raw.clone() };
                return Some((token, duplicate.to_string()));
            }
            if let Some(declared) = schema.key(raw) {
                if declared.written_form() == ClientConfigKeyWrittenForm::Keyword {
                    if declared.block == block {
                        return None;
                    }
                    let wrong_block = ClientConfigSchemaError::WrongBlock {
                        key: raw.clone(),
                        expected: declared.block,
                        found: block,
                    };
                    return Some((token, wrong_block.to_string()));
                }
                return Some((token, unknown_unquoted_key_error(schema, block, raw)));
            }
            if let Some(message) = wrong_case_key_error(schema, block, raw) {
                return Some((token, message));
            }
            Some((token, unknown_unquoted_key_error(schema, block, raw)))
        }
        Token::Word(Word::UnknownWord(raw)) => Some((
            Token::Word(Word::UnknownWord(raw.clone())),
            unknown_unquoted_key_error(schema, block, raw),
        )),
        Token::StringLiteral(key) if !schema.accepts_quoted_key(block, key) => Some((
            Token::StringLiteral(key.clone()),
            disallowed_quoted_key_error(schema, block, key),
        )),
        _ => None,
    }
}

fn delegated_namespace_label(namespace: ClientConfigNamespace) -> &'static str {
    match namespace {
        ClientConfigNamespace::All => "config_key",
        ClientConfigNamespace::Prefix("s3.") => "s3_config_key",
        ClientConfigNamespace::Prefix("client.") => "client_config_key",
        ClientConfigNamespace::Prefix("gcs.") => "gcs_config_key",
        ClientConfigNamespace::Prefix("adls.") => "adls_config_key",
        ClientConfigNamespace::Prefix("header.") => "header_config_key",
        ClientConfigNamespace::Prefix(_) => "config_key",
    }
}

fn remaining_block_key_choices<'src>(
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    entries: &[ClientConfigEntry],
    allow_close: bool,
) -> Vec<Boxed<'src, 'src, &'src [Token], Option<String>, extra::Err<ParseError<'src>>>> {
    let mut next = Vec::new();
    let mut block_declares_any_key = false;
    for key in schema.keys() {
        if key.block != block {
            continue;
        }
        block_declares_any_key = true;
        if entries.iter().any(|entry| entry.key == key.name) {
            continue;
        }
        let name = key.name;
        match key.written_form() {
            ClientConfigKeyWrittenForm::Keyword => {
                let iden = declared_client_key_identifier(name);
                next.push(
                    exact_lower_kw(iden, name)
                        .map(|matched| Some(matched.to_string()))
                        .boxed(),
                );
            }
            ClientConfigKeyWrittenForm::Quoted => {
                let owned = name.to_string();
                next.push(
                    just(Token::StringLiteral(owned.clone()))
                        .to(Some(owned))
                        .boxed(),
                );
            }
        }
    }
    if !block_declares_any_key && block != ClientConfigBlock::Query {
        for &namespace in schema.namespaces() {
            let label = delegated_namespace_label(namespace);
            next.push(
                select! {
                    Token::StringLiteral(key) if schema.accepts_quoted_key(block, &key) => Some(key),
                }
                .labelled(label)
                .boxed(),
            );
        }
    }
    if allow_close {
        next.push(tok(Token::RBrace).to(None).boxed());
    }
    next
}

fn config_block_keyword(block: ClientConfigBlock) -> Identifier {
    match block {
        ClientConfigBlock::Global => Identifier::Config,
        ClientConfigBlock::Ingestor => Identifier::Ingestor,
        ClientConfigBlock::Emitter => Identifier::Emitter,
        ClientConfigBlock::Query => Identifier::Query,
    }
}

fn create_config_block<'src>(
    connector: ConnectorKind,
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
) -> impl Parser<'src, &'src [Token], Vec<ClientConfigEntry>, extra::Err<ParseError<'src>>> + Clone
{
    let keyword = config_block_keyword(block);
    let head = if schema.supports_block(block) {
        kw(keyword).boxed()
    } else {
        // Accept explicit input so the registry can name the unsupported block or misplaced key.
        unlabelled_kw(keyword).boxed()
    };
    head.ignore_then(transport_config(connector, schema, block, 0))
}

fn create_config<'src>(
    connector: ConnectorKind,
    schema: ClientConfigSchema,
) -> impl Parser<'src, &'src [Token], ClientConfig, extra::Err<ParseError<'src>>> + Clone {
    create_config_block(connector, schema, ClientConfigBlock::Global)
        .then(create_config_block(connector, schema, ClientConfigBlock::Ingestor).or_not())
        .then(create_config_block(connector, schema, ClientConfigBlock::Emitter).or_not())
        .then(create_config_block(connector, schema, ClientConfigBlock::Query).or_not())
        .map(|(((global, ingestor), emitter), query)| ClientConfig {
            global,
            ingestor,
            emitter,
            query,
        })
        .boxed()
}

fn config_value<'src>()
-> impl Parser<'src, &'src [Token], String, extra::Err<ParseError<'src>>> + Clone {
    scalar_value().labelled("config_value")
}

fn client_mount<'src>() -> impl Parser<
    'src,
    &'src [Token],
    Option<ClientResourceMount<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    kw(Identifier::Mount)
        .ignore_then(resource_ref().labelled("resource_name"))
        .then(resource_version_clause())
        .map(|(resource, version)| ClientResourceMount { resource, version })
        .or_not()
}

/// The `POOL SIZE MIN <n> MAX <n>` bounds every pool-capable client declares.
///
/// `POOL SIZE` opens the clause and its two bounds follow as one unit, so the ordering check has
/// both counts and a single span to blame, and a client type that has no pool cannot pick up half
/// of the contract.
fn client_pool_bounds<'src>()
-> impl Parser<'src, &'src [Token], ClientPoolBounds, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Pool, Identifier::Size)
        .ignore_then(kw(Identifier::Min))
        .ignore_then(u32_value("min_pool_size"))
        .then_ignore(kw(Identifier::Max))
        .then(nonzero_u32_value(
            "max_pool_size",
            "maximum pool size must be greater than zero",
        ))
        .try_map(|(minimum, maximum), span| {
            ClientPoolBounds::new(minimum, maximum)
                .map_err(|error| Rich::custom(span, error.to_string()))
        })
        .boxed()
}

fn max_requests_value<'src>()
-> impl Parser<'src, &'src [Token], NonZeroU32, extra::Err<ParseError<'src>>> + Clone {
    nonzero_u32_value("max_requests", "maximum requests must be greater than zero")
}

/// `MAX REQUESTS <count>`: how many requests a client runs together on a node.
fn max_requests_clause<'src>()
-> impl Parser<'src, &'src [Token], NonZeroU32, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Max, Identifier::Requests).ignore_then(max_requests_value())
}

/// The shape every connector-headed client definition shares.
///
/// `before_mount` is the one part that varies: the two declared bounds of a pool-capable
/// client, the request limit a client may or must state, the optional signaling protocol of a
/// WebSockets client, and nothing at all for the rest.
/// Keeping one chain is what makes `IF NOT EXISTS`, the name, the mount, the configuration block
/// and the optional terminator identical for every client type.
fn create_client_parser<'src, B: 'src, T: nervix_models::EntityMetadata + Clone + 'src>(
    connector_kind: ConnectorKind,
    connector: Identifier,
    schema: ClientConfigSchema,
    before_mount: impl Parser<'src, &'src [Token], B, extra::Err<ParseError<'src>>> + Clone + 'src,
    build: impl Fn(
        ClientName,
        B,
        Option<ClientResourceMount<RequestedResourceVersion>>,
        ClientConfig,
    ) -> T
    + Clone
    + 'src,
) -> impl Parser<'src, &'src [Token], CreateStatement<T>, extra::Err<ParseError<'src>>> + Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw_phrase2(connector, Identifier::Client))
            .then(client_name())
            .then(before_mount)
            .then(client_mount())
            .then(create_config(connector_kind, schema))
            .map(move |((((if_not_exists, name), between), mount), config)| {
                CreateStatement::new(build(name, between, mount, config), if_not_exists)
            })
    })
}

macro_rules! declare_client_parsers {
    (
        before_websockets {
            $($before_parser:ident: $BeforeKeyword:ident => $BeforeClient:ident($BeforeVariant:ident),)+
        }
        after_websockets {
            $($after_parser:ident: $AfterKeyword:ident => $AfterClient:ident($AfterVariant:ident),)+
        }
        pooled {
            $($pooled_parser:ident: $PooledKeyword:ident => $PooledClient:ident($PooledVariant:ident),)+
        }
        request_limit {
            $($limited_parser:ident: $LimitedKeyword:ident => $LimitedClient:ident($LimitedVariant:ident),)+
        }
        required_request_limit {
            $($stated_parser:ident: $StatedKeyword:ident => $StatedClient:ident($StatedVariant:ident),)+
        }
    ) => {
        $(
            pub fn $before_parser<'src>() -> impl Parser<
                'src,
                &'src [Token],
                CreateStatement<$BeforeClient<RequestedResourceVersion>>,
                extra::Err<ParseError<'src>>,
            > + Clone {
                create_client_parser(
                    <$BeforeClient<RequestedResourceVersion>>::CONNECTOR,
                    Identifier::$BeforeKeyword,
                    <$BeforeClient<RequestedResourceVersion>>::DECLARATION.config,
                    empty(),
                    |name, (), mount, config| $BeforeClient {
                        labels: Default::default(),
                        name,
                        mount,
                        config,
                    },
                )
            }
        )+
        $(
            pub fn $after_parser<'src>() -> impl Parser<
                'src,
                &'src [Token],
                CreateStatement<$AfterClient<RequestedResourceVersion>>,
                extra::Err<ParseError<'src>>,
            > + Clone {
                create_client_parser(
                    <$AfterClient<RequestedResourceVersion>>::CONNECTOR,
                    Identifier::$AfterKeyword,
                    <$AfterClient<RequestedResourceVersion>>::DECLARATION.config,
                    empty(),
                    |name, (), mount, config| $AfterClient {
                        labels: Default::default(),
                        name,
                        mount,
                        config,
                    },
                )
            }
        )+
        $(
            pub fn $pooled_parser<'src>() -> impl Parser<
                'src,
                &'src [Token],
                CreateStatement<$PooledClient<RequestedResourceVersion>>,
                extra::Err<ParseError<'src>>,
            > + Clone {
                create_client_parser(
                    <$PooledClient<RequestedResourceVersion>>::CONNECTOR,
                    Identifier::$PooledKeyword,
                    <$PooledClient<RequestedResourceVersion>>::DECLARATION.config,
                    client_pool_bounds(),
                    |name, pool, mount, config| $PooledClient {
                        labels: Default::default(),
                        name,
                        pool,
                        mount,
                        config,
                    },
                )
            }
        )+

        $(
            pub fn $limited_parser<'src>() -> impl Parser<
                'src,
                &'src [Token],
                CreateStatement<$LimitedClient<RequestedResourceVersion>>,
                extra::Err<ParseError<'src>>,
            > + Clone {
                create_client_parser(
                    <$LimitedClient<RequestedResourceVersion>>::CONNECTOR,
                    Identifier::$LimitedKeyword,
                    <$LimitedClient<RequestedResourceVersion>>::DECLARATION.config,
                    max_requests_clause().or_not(),
                    |name, max_requests, mount, config| $LimitedClient {
                        labels: Default::default(),
                        name,
                        max_requests,
                        mount,
                        config,
                    },
                )
            }
        )+
        $(
            pub fn $stated_parser<'src>() -> impl Parser<
                'src,
                &'src [Token],
                CreateStatement<$StatedClient<RequestedResourceVersion>>,
                extra::Err<ParseError<'src>>,
            > + Clone {
                create_client_parser(
                    <$StatedClient<RequestedResourceVersion>>::CONNECTOR,
                    Identifier::$StatedKeyword,
                    <$StatedClient<RequestedResourceVersion>>::DECLARATION.config,
                    max_requests_clause(),
                    |name, max_requests, mount, config| $StatedClient {
                        labels: Default::default(),
                        name,
                        max_requests,
                        mount,
                        config,
                    },
                )
            }
        )+

        pub fn create_client_model_parser<'src>() -> impl Parser<
            'src,
            &'src [Token],
            CreateStatement<Box<Model<RequestedResourceVersion>>>,
            extra::Err<ParseError<'src>>,
        > + Clone {
            boxed_choice!(
                $(
                    $before_parser().map(|create| {
                        create.map_body(Model::$BeforeVariant).map_body(Box::new)
                    }),
                )+
                create_client_websockets_parser().map(|create| {
                    create
                        .map_body(Model::ClientWebsockets)
                        .map_body(Box::new)
                }),
                $(
                    $after_parser().map(|create| {
                        create.map_body(Model::$AfterVariant).map_body(Box::new)
                    }),
                )+
                $(
                    $pooled_parser().map(|create| {
                        create.map_body(Model::$PooledVariant).map_body(Box::new)
                    }),
                )+
                $(
                    $limited_parser().map(|create| {
                        create.map_body(Model::$LimitedVariant).map_body(Box::new)
                    }),
                )+
                $(
                    $stated_parser().map(|create| {
                        create.map_body(Model::$StatedVariant).map_body(Box::new)
                    }),
                )+
            )
        }
    };
}

declare_client_parsers! {
    before_websockets {
        create_client_kafka_parser: Kafka => CreateClientKafka(ClientKafka),
        create_client_pulsar_parser: Pulsar => CreateClientPulsar(ClientPulsar),
        create_client_sentry_parser: Sentry => CreateClientSentry(ClientSentry),
        create_client_otel_parser: Otel => CreateClientOtel(ClientOtel),
        create_client_prometheus_parser: Prometheus => CreateClientPrometheus(ClientPrometheus),
        create_client_rabbitmq_parser: Rabbitmq => CreateClientRabbitMq(ClientRabbitMq),
        create_client_mqtt_parser: Mqtt => CreateClientMqtt(ClientMqtt),
        create_client_nats_parser: Nats => CreateClientNats(ClientNats),
        create_client_zeromq_parser: Zeromq => CreateClientZeroMq(ClientZeroMq),
        create_client_sqs_parser: Sqs => CreateClientSqs(ClientSqs),
        create_client_s3_parser: S3 => CreateClientS3(ClientS3),
        create_client_gcs_parser: Gcs => CreateClientGcs(ClientGcs),
        create_client_azure_blob_parser: AzureBlob => CreateClientAzureBlob(ClientAzureBlob),
        create_client_iceberg_rest_parser: IcebergRest => CreateClientIcebergRest(ClientIcebergRest),
    }
    after_websockets {
        create_client_syslog_parser: Syslog => CreateClientSyslog(ClientSyslog),
    }
    pooled {
        create_client_redis_parser: Redis => CreateClientRedis(ClientRedis),
        create_client_postgres_parser: Postgres => CreateClientPostgres(ClientPostgres),
        create_client_mysql_parser: Mysql => CreateClientMySql(ClientMySql),
        create_client_mongodb_parser: Mongodb => CreateClientMongoDb(ClientMongoDb),
    }
    request_limit {
        create_client_http_parser: Http => CreateClientHttp(ClientHttp),
        create_client_clickhouse_parser: Clickhouse => CreateClientClickHouse(ClientClickHouse),
    }
    required_request_limit {
        create_client_bigquery_parser: Bigquery => CreateClientBigQuery(ClientBigQuery),
        create_client_snowflake_parser: Snowflake => CreateClientSnowflake(ClientSnowflake),
        create_client_elasticsearch_parser: Elasticsearch => CreateClientElasticsearch(ClientElasticsearch),
    }
}

pub fn create_client_websockets_parser<'src>() -> impl Parser<
    'src,
    &'src [Token],
    CreateStatement<CreateClientWebsockets<RequestedResourceVersion>>,
    extra::Err<ParseError<'src>>,
> + Clone {
    create_client_parser(
        <CreateClientWebsockets<RequestedResourceVersion>>::CONNECTOR,
        Identifier::Websockets,
        <CreateClientWebsockets<RequestedResourceVersion>>::DECLARATION.config,
        signaling_protocol_clause().or_not(),
        |name, signaling_protocol, mount, config| CreateClientWebsockets {
            labels: Default::default(),
            name,
            mount,
            signaling_protocol,
            config,
        },
    )
}

fn unsupported_query_config<'src>(
    minimum_entries: usize,
) -> Boxed<'src, 'src, &'src [Token], Vec<ClientConfigEntry>, extra::Err<ParseError<'src>>> {
    let key = choice((string_lit(), word_raw()));
    let entry = key
        .then_ignore(tok(Token::Eq))
        .then(config_value())
        .map(|(key, value)| ClientConfigEntry { key, value });
    entry
        .separated_by(tok(Token::Comma))
        .at_least(minimum_entries)
        .allow_trailing()
        .collect::<Vec<_>>()
        .delimited_by(tok(Token::LBrace), tok(Token::RBrace))
        .boxed()
}

fn transport_config<'src>(
    connector: ConnectorKind,
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    minimum_entries: usize,
) -> Boxed<'src, 'src, &'src [Token], Vec<ClientConfigEntry>, extra::Err<ParseError<'src>>> {
    if block == ClientConfigBlock::Query && !schema.supports_block(block) {
        return unsupported_query_config(minimum_entries);
    }
    let value = config_value();
    custom(move |input| {
        let mut entries: Vec<ClientConfigEntry> = Vec::new();
        input.parse(tok(Token::LBrace))?;
        loop {
            if let Some((token, message)) =
                refusal_at_peek(schema, block, &entries, input.peek_ref())
            {
                return input.parse(
                    just(token).try_map(move |_, span| Err(Rich::custom(span, message.clone()))),
                );
            }
            let key = if let Some(Token::StringLiteral(raw)) = input.peek_ref()
                && schema.accepts_quoted_key(block, raw)
            {
                let owned = raw.clone();
                input.parse(just(Token::StringLiteral(owned.clone())).to(owned))?
            } else {
                let allow_close = entries.len() >= minimum_entries;
                let next = remaining_block_key_choices(schema, block, &entries, allow_close);
                if next.is_empty() {
                    let message =
                        ClientConfigSchemaError::UnsupportedBlock { connector, block }.to_string();
                    return input.parse(
                        any().try_map(move |_, span| Err(Rich::custom(span, message.clone()))),
                    );
                }
                let Some(name) = input.parse(choice(next))? else {
                    return Ok(entries);
                };
                name
            };
            input.parse(tok(Token::Eq))?;
            let entry_value = input.parse(value.clone())?;
            entries.push(ClientConfigEntry {
                key,
                value: entry_value,
            });
            let more = input.parse(choice((
                tok(Token::Comma).to(true),
                tok(Token::RBrace).to(false),
            )))?;
            if !more {
                return Ok(entries);
            }
        }
    })
    .boxed()
}

fn connector_client_head<'src>(
    connector: ConnectorKind,
) -> impl Parser<'src, &'src [Token], (), extra::Err<ParseError<'src>>> + Clone {
    let keyword = connector
        .keyword()
        .parse::<Identifier>()
        .assured("every declared connector keyword belongs to the shared token definition");
    kw_phrase2(keyword, Identifier::Client)
}

fn alter_config_block<'src>(
    connector: ConnectorKind,
    schema: ClientConfigSchema,
    block: ClientConfigBlock,
    leading: bool,
) -> impl Parser<'src, &'src [Token], Vec<ClientConfigEntry>, extra::Err<ParseError<'src>>> + Clone
{
    let keyword = config_block_keyword(block);
    let head = if leading {
        if schema.supports_block(block) {
            kw_phrase2(Identifier::Set, keyword).boxed()
        } else {
            unlabelled_kw(Identifier::Set)
                .ignore_then(unlabelled_kw(keyword))
                .boxed()
        }
    } else if schema.supports_block(block) {
        kw(keyword).boxed()
    } else {
        unlabelled_kw(keyword).boxed()
    };
    head.ignore_then(transport_config(connector, schema, block, 1))
        .boxed()
}

fn alter_config_patch<'src>(
    connector: ConnectorKind,
    schema: ClientConfigSchema,
) -> impl Parser<'src, &'src [Token], ClientConfig, extra::Err<ParseError<'src>>> + Clone {
    use ClientConfigBlock::{Emitter, Global, Ingestor, Query};
    let tail = |block| alter_config_block(connector, schema, block, false).or_not();
    choice((
        alter_config_block(connector, schema, Global, true)
            .then(tail(Ingestor))
            .then(tail(Emitter))
            .then(tail(Query))
            .map(|(((global, ingestor), emitter), query)| ClientConfig {
                global,
                ingestor,
                emitter,
                query,
            })
            .boxed(),
        alter_config_block(connector, schema, Ingestor, true)
            .then(tail(Emitter))
            .then(tail(Query))
            .map(|((ingestor, emitter), query)| ClientConfig {
                ingestor: Some(ingestor),
                emitter,
                query,
                ..ClientConfig::default()
            })
            .boxed(),
        alter_config_block(connector, schema, Emitter, true)
            .then(tail(Query))
            .map(|(emitter, query)| ClientConfig {
                emitter: Some(emitter),
                query,
                ..ClientConfig::default()
            })
            .boxed(),
        alter_config_block(connector, schema, Query, true)
            .map(|query| ClientConfig {
                query: Some(query),
                ..ClientConfig::default()
            })
            .boxed(),
    ))
    .boxed()
}

fn alter_declared_client<'src>(
    connector: ConnectorKind,
    declaration: ClientDeclaration,
) -> impl Parser<'src, &'src [Token], AlterClient, extra::Err<ParseError<'src>>> + Clone {
    let mut operations = vec![
        alter_config_patch(connector, declaration.config)
            .map(AlterClientOperation::SetConfig)
            .boxed(),
    ];
    if declaration.supports_request_limit() {
        operations.push(
            kw_phrase3(Identifier::Set, Identifier::Max, Identifier::Requests)
                .ignore_then(max_requests_value())
                .map(AlterClientOperation::SetMaxRequests)
                .boxed(),
        );
    }
    connector_client_head(connector)
        .ignore_then(client_ref())
        .then(choice(operations))
        .map(move |(client, operation)| AlterClient {
            connector,
            client,
            operation,
        })
        .boxed()
}

pub(crate) fn alter_client_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterClient, extra::Err<ParseError<'src>>> + Clone {
    let mut alternatives = Vec::new();
    for connector in ConnectorKind::iter() {
        let Some(declaration) = ClientDeclaration::of(connector) else {
            continue;
        };
        alternatives.push(alter_declared_client(connector, declaration).boxed());
    }
    kw(Identifier::Alter)
        .ignore_then(choice(alternatives))
        .then_ignore(tok(Token::Semicolon).or_not())
        .boxed()
}

pub fn parse_create_client_kafka_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateClientKafka<RequestedResourceVersion>>, Vec<ParseError<'_>>> {
    let out = create_client_kafka_parser()
        .then_ignore(end())
        .parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_client_kafka(
    input: &str,
) -> error_stack::Result<
    CreateStatement<CreateClientKafka<RequestedResourceVersion>>,
    ParseFromSourceError,
> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_client_kafka_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_client_kafka(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_client_kafka_parser())
}

#[cfg(test)]
mod conformance_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::lex;

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|t| t.token)
            .collect()
    }

    #[test]
    fn parses_client_kafka_config() {
        let input = r#"
            CREATE KAFKA CLIENT kafka_main
              CONFIG {
                'bootstrap.servers' = 'host1:9092,host2:9092',
                'group.id' = 'my-consumer-group',
                'auto.offset.reset' = 'earliest',
                'enable.auto.commit' = true
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_client_kafka_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "kafka_main");
        assert_eq!(parsed.config.global.len(), 4);
        assert_eq!(parsed.config.global[0].key, "bootstrap.servers");
        assert_eq!(parsed.config.global[0].value, "host1:9092,host2:9092");
        assert_eq!(parsed.config.global[3].key, "enable.auto.commit");
        assert_eq!(parsed.config.global[3].value, "true");
    }

    #[test]
    fn parses_client_kafka_mount_clause() {
        let input = r#"
            CREATE KAFKA CLIENT kafka_tls
              MOUNT dev_tls VERSION 4
              CONFIG {
                'ssl.ca.location' = '{{dev_tls}}/ca.pem'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = parse_create_client_kafka_tokens(&tokens).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "kafka_tls");
        assert_eq!(
            parsed.mount.as_ref().map(|mount| mount.resource.as_str()),
            Some("dev_tls")
        );
        assert_eq!(
            parsed.mount.as_ref().map(|mount| mount.version),
            Some(RequestedResourceVersion::Number(4))
        );
        assert_eq!(parsed.config.global[0].value, "{{dev_tls}}/ca.pem");
    }

    #[test]
    fn parses_syslog_client_with_resource_mount() {
        let tokens = to_tokens(
            "CREATE SYSLOG CLIENT syslog_tls MOUNT tls_bundle VERSION LATEST CONFIG { protocol = \
             'tls', addr = 'logs.example.com:6514', tls_cert_file = '{{tls_bundle}}/cert.pem' } \
             EMITTER { tls_ca_file = '{{tls_bundle}}/ca.pem' };",
        );
        let parsed = create_client_syslog_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "syslog_tls");
        assert_eq!(
            parsed.mount.as_ref().map(|mount| mount.resource.as_str()),
            Some("tls_bundle")
        );
        assert_eq!(
            parsed.mount.as_ref().map(|mount| mount.version),
            Some(RequestedResourceVersion::Latest)
        );
        assert_eq!(parsed.config.global.len(), 3);
        assert_eq!(parsed.config.emitter.as_ref().map(Vec::len), Some(1));
    }

    #[test]
    fn parses_client_gcs_config() {
        let input = r#"
            CREATE GCS CLIENT gcs_main
              CONFIG {
                service_path = 'http://127.0.0.1:4443',
                no_auth = true
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_gcs_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "gcs_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "service_path");
        assert_eq!(parsed.config.global[0].value, "http://127.0.0.1:4443");
        assert_eq!(parsed.config.global[1].key, "no_auth");
        assert_eq!(parsed.config.global[1].value, "true");
    }

    #[test]
    fn parses_client_azure_blob_config() {
        let input = r#"
            CREATE AZURE_BLOB CLIENT azure_main
              CONFIG {
                account_name = 'devstoreaccount1',
                account_key = 'local-key'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_azure_blob_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "azure_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "account_name");
        assert_eq!(parsed.config.global[0].value, "devstoreaccount1");
        assert_eq!(parsed.config.global[1].key, "account_key");
        assert_eq!(parsed.config.global[1].value, "local-key");
    }

    #[test]
    fn parses_client_iceberg_rest_config() {
        let input = r#"
            CREATE ICEBERG_REST CLIENT iceberg_catalog
              CONFIG {
                uri = 'http://127.0.0.1:8181',
                warehouse = 's3://nervix-iceberg/warehouse',
                'oauth2-server-uri' = 'http://127.0.0.1:8181/oauth',
                'scope' = 'catalog',
                'header.x-custom' = 'v1'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_iceberg_rest_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "iceberg_catalog");
        assert_eq!(parsed.config.global.len(), 5);
        assert_eq!(parsed.config.global[0].key, "uri");
        assert_eq!(parsed.config.global[0].value, "http://127.0.0.1:8181");
        assert_eq!(parsed.config.global[1].key, "warehouse");
        assert_eq!(
            parsed.config.global[1].value,
            "s3://nervix-iceberg/warehouse"
        );
        assert_eq!(parsed.config.global[2].key, "oauth2-server-uri");
        assert_eq!(parsed.config.global[3].key, "scope");
        assert_eq!(parsed.config.global[4].key, "header.x-custom");
    }

    #[test]
    fn parses_client_pulsar_config() {
        let input = r#"
            CREATE PULSAR CLIENT pulsar_main
              CONFIG {
                addr = 'pulsar://127.0.0.1:6650',
                namespace = 'public/default'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_pulsar_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "pulsar_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[0].value, "pulsar://127.0.0.1:6650");
        assert_eq!(parsed.config.global[1].key, "namespace");
    }

    #[test]
    fn fails_without_config_block() {
        let tokens = to_tokens("CREATE KAFKA CLIENT kafka_main CONFIG;");
        let errs = parse_create_client_kafka_tokens(&tokens).expect_err("must fail");
        assert!(!errs.is_empty());
    }

    #[test]
    fn fails_when_mount_has_no_resource_name() {
        let tokens = to_tokens("CREATE KAFKA CLIENT kafka_main MOUNT CONFIG { 'a' = 'b' };");
        let errs = parse_create_client_kafka_tokens(&tokens).expect_err("must fail");
        assert!(!errs.is_empty());
    }

    #[test]
    fn mount_context_suggests_config_without_type_leakage() {
        let input = "CREATE KAFKA CLIENT kafka_main MOUNT dev_tls VERSION 1 ";
        let suggestions = suggest_create_client_kafka(input, input.len());
        assert!(suggestions.contains(&"CONFIG".to_string()));
        assert!(!suggestions.contains(&"HTTP".to_string()));
        assert!(!suggestions.contains(&"RABBITMQ".to_string()));
    }

    #[test]
    fn mount_requires_a_resource_version() {
        let input = "CREATE KAFKA CLIENT kafka_main MOUNT dev_tls CONFIG { 'a' = 'b' };";
        assert!(parse_create_client_kafka(input).is_err());
    }

    #[test]
    fn mount_context_requires_version_then_suggests_available_versions() {
        let after_resource = "CREATE KAFKA CLIENT kafka_main MOUNT dev_tls ";
        let suggestions = suggest_create_client_kafka(after_resource, after_resource.len());
        assert_eq!(suggestions, vec!["VERSION".to_string()]);

        let after_version = "CREATE KAFKA CLIENT kafka_main MOUNT dev_tls VERSION ";
        let suggestions = suggest_create_client_kafka(after_version, after_version.len());
        assert!(suggestions.contains(&"LATEST".to_string()));
        assert!(suggestions.contains(&"completed_resource_version".to_string()));
        assert!(!suggestions.contains(&"CONFIG".to_string()));
    }

    #[test]
    fn parses_client_rabbitmq_config() {
        let input = r#"
            CREATE RABBITMQ CLIENT rabbit_main
              CONFIG {
                addr = 'amqp://guest:guest@localhost:5672/%2f',
                connect_timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_rabbitmq_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "rabbit_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(
            parsed.config.global[0].value,
            "amqp://guest:guest@localhost:5672/%2f"
        );
        assert_eq!(parsed.config.global[1].key, "connect_timeout_ms");
    }

    #[test]
    fn parses_client_http_config() {
        let input = r#"
            CREATE HTTP CLIENT http_main
              CONFIG {
                endpoint = 'https://api.example.com/events',
                timeout_ms = 5000,
                'secret.api_key' = 'top-secret'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_http_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "http_main");
        assert_eq!(parsed.config.global.len(), 3);
        assert_eq!(parsed.config.global[0].key, "endpoint");
        assert_eq!(
            parsed.config.global[0].value,
            "https://api.example.com/events"
        );
        assert_eq!(parsed.config.global[1].key, "timeout_ms");
        assert_eq!(parsed.config.global[2].key, "secret.api_key");
    }

    #[test]
    fn parses_client_sentry_config() {
        let input = r#"
            CREATE SENTRY CLIENT sentry_main
              CONFIG {
                dsn = 'https://public@sentry.example.com/42',
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_sentry_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "sentry_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "dsn");
        assert_eq!(
            parsed.config.global[0].value,
            "https://public@sentry.example.com/42"
        );
        assert_eq!(parsed.config.global[1].key, "timeout_ms");
    }

    #[test]
    fn parses_client_s3_config() {
        let input = r#"
            CREATE S3 CLIENT s3_main
              CONFIG {
                endpoint = 'http://127.0.0.1:9900',
                region = 'us-east-1',
                access_key_id = 'rustfsadmin',
                secret_access_key = 'rustfsadmin',
                path_style_access = true,
                's3.sse.type' = 'kms'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_s3_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "s3_main");
        assert_eq!(parsed.config.global.len(), 6);
        assert_eq!(parsed.config.global[0].key, "endpoint");
        assert_eq!(parsed.config.global[0].value, "http://127.0.0.1:9900");
        assert_eq!(parsed.config.global[4].key, "path_style_access");
        assert_eq!(parsed.config.global[4].value, "true");
        assert_eq!(parsed.config.global[5].key, "s3.sse.type");
    }

    #[test]
    fn parses_client_clickhouse_config() {
        let input = r#"
            CREATE CLICKHOUSE CLIENT clickhouse_main
              CONFIG {
                addr = 'http://127.0.0.1:8123',
                database = 'default',
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_clickhouse_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "clickhouse_main");
        assert_eq!(parsed.config.global.len(), 3);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[0].value, "http://127.0.0.1:8123");
        assert_eq!(parsed.config.global[2].key, "timeout_ms");
        assert_eq!(parsed.config.global[2].value, "5000");
    }

    #[test]
    fn a_snowflake_client_states_its_request_limit_mount_and_one_use() {
        let input = r#"
            CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
              MOUNT writer_identity VERSION 1
              CONFIG { endpoint = 'https://example-test.snowflakecomputing.com',
                       database = 'LAB', schema = 'PUBLIC', warehouse = 'COMPUTE_WH',
                       role = 'READINGS_WRITER', token_file = '{{ writer_identity }}/pat',
                       connect_timeout_ms = 5000, status_interval_ms = 250 }
              EMITTER { timeout_ms = 30000 };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_snowflake_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "readings_writer");
        assert_eq!(parsed.max_requests.get(), 4);
        let mount = parsed.mount.as_ref().expect("the client mounts a resource");
        assert_eq!(mount.resource.as_str(), "writer_identity");
        assert_eq!(mount.version, RequestedResourceVersion::Number(1));
        let mut settings = Vec::new();
        for entry in &parsed.config.global {
            settings.push([entry.key.as_str(), entry.value.as_str()]);
        }
        assert_eq!(
            settings,
            [
                ["endpoint", "https://example-test.snowflakecomputing.com"],
                ["database", "LAB"],
                ["schema", "PUBLIC"],
                ["warehouse", "COMPUTE_WH"],
                ["role", "READINGS_WRITER"],
                ["token_file", "{{ writer_identity }}/pat"],
                ["connect_timeout_ms", "5000"],
                ["status_interval_ms", "250"],
            ]
        );
        let emitter = parsed
            .config
            .block(ClientConfigBlock::Emitter)
            .expect("the client writes its emitter settings");
        assert_eq!(emitter.len(), 1);
        assert_eq!(emitter[0].key, "timeout_ms");
        assert_eq!(emitter[0].value, "30000");
    }

    #[test]
    fn a_snowflake_client_accepts_key_pair_settings_as_unquoted_keywords() {
        let input = r#"
            CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
              MOUNT writer_identity VERSION 2
              CONFIG { endpoint = 'https://example-test.snowflakecomputing.com',
                       database = 'LAB', schema = 'PUBLIC', warehouse = 'COMPUTE_WH',
                       role = 'READINGS_WRITER', account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER',
                       private_key_file = '{{ writer_identity }}/writer.p8',
                       connect_timeout_ms = 5000, status_interval_ms = 250 }
              EMITTER { timeout_ms = 30000 };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_snowflake_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("key-pair client parse should succeed");

        let settings: Vec<[&str; 2]> = parsed
            .config
            .global
            .iter()
            .map(|entry| [entry.key.as_str(), entry.value.as_str()])
            .collect();
        assert_eq!(
            settings,
            [
                ["endpoint", "https://example-test.snowflakecomputing.com"],
                ["database", "LAB"],
                ["schema", "PUBLIC"],
                ["warehouse", "COMPUTE_WH"],
                ["role", "READINGS_WRITER"],
                ["account", "EXAMPLE-TEST"],
                ["user", "DEVICE_WRITER"],
                ["private_key_file", "{{ writer_identity }}/writer.p8"],
                ["connect_timeout_ms", "5000"],
                ["status_interval_ms", "250"],
            ]
        );
    }

    #[test]
    fn a_bigquery_client_accepts_workload_service_account_as_an_unquoted_keyword() {
        let input = r#"
            CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
              CONFIG { endpoint = 'https://bigquery.googleapis.com',
                       project = 'nervix-test', dataset = 'lab',
                       WORKLOAD_SERVICE_ACCOUNT = 'writer@nervix-test.iam.gserviceaccount.com',
                       connect_timeout_ms = 5000 }
              EMITTER { write_endpoint = 'https://bigquerystorage.googleapis.com',
                        timeout_ms = 30000 };
        "#;

        let tokens = to_tokens(input);
        let refused = create_client_bigquery_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result();
        assert!(
            refused.is_err(),
            "a setting has its one lower-case spelling"
        );

        let tokens =
            to_tokens(&input.replace("WORKLOAD_SERVICE_ACCOUNT", "workload_service_account"));
        let parsed = create_client_bigquery_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("a client that signs in as a service account needs no mount");

        assert_eq!(parsed.mount, None);
        let settings: Vec<[&str; 2]> = parsed
            .config
            .global
            .iter()
            .map(|entry| [entry.key.as_str(), entry.value.as_str()])
            .collect();
        assert_eq!(
            settings,
            [
                ["endpoint", "https://bigquery.googleapis.com"],
                ["project", "nervix-test"],
                ["dataset", "lab"],
                [
                    "workload_service_account",
                    "writer@nervix-test.iam.gserviceaccount.com"
                ],
                ["connect_timeout_ms", "5000"],
            ]
        );
    }

    #[test]
    fn parses_client_postgres_config() {
        let input = r#"
            CREATE POSTGRES CLIENT postgres_main
              POOL SIZE MIN 2 MAX 8
              CONFIG {
                addr = 'postgresql://postgres:nervix@127.0.0.1:5432/postgres?sslmode=disable',
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_postgres_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "postgres_main");
        assert_eq!(parsed.pool.minimum(), 2);
        assert_eq!(parsed.pool.maximum().get(), 8);
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(
            parsed.config.global[0].value,
            "postgresql://postgres:nervix@127.0.0.1:5432/postgres?sslmode=disable"
        );
        assert_eq!(parsed.config.global[1].key, "timeout_ms");
    }

    #[test]
    fn parses_client_mysql_config() {
        let input = r#"
            CREATE MYSQL CLIENT mysql_main
              POOL SIZE MIN 0 MAX 8
              CONFIG {
                addr = 'mysql://nervix:nervix@127.0.0.1:3306/nervix',
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_mysql_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "mysql_main");
        assert_eq!(parsed.pool.minimum(), 0);
        assert_eq!(parsed.pool.maximum().get(), 8);
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(
            parsed.config.global[0].value,
            "mysql://nervix:nervix@127.0.0.1:3306/nervix"
        );
        assert_eq!(parsed.config.global[1].key, "timeout_ms");
    }

    #[test]
    fn parses_client_mongodb_config() {
        let input = r#"
            CREATE MONGODB CLIENT mongodb_main
              POOL SIZE MIN 3 MAX 3
              CONFIG {
                addr = 'mongodb://root:nervix@127.0.0.1:27017/nervix?authSource=admin',
                database = 'nervix'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_mongodb_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "mongodb_main");
        assert_eq!(parsed.pool.minimum(), 3);
        assert_eq!(parsed.pool.maximum().get(), 3);
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(
            parsed.config.global[0].value,
            "mongodb://root:nervix@127.0.0.1:27017/nervix?authSource=admin"
        );
        assert_eq!(parsed.config.global[1].key, "database");
    }

    #[test]
    fn parses_client_redis_config() {
        let input = r#"
            CREATE REDIS CLIENT redis_main
              POOL SIZE MIN 1 MAX 4
              CONFIG {
                addr = 'redis://127.0.0.1:6379/',
                connect_timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_redis_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "redis_main");
        assert_eq!(parsed.pool.minimum(), 1);
        assert_eq!(parsed.pool.maximum().get(), 4);
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[0].value, "redis://127.0.0.1:6379/");
        assert_eq!(parsed.config.global[1].key, "connect_timeout_ms");
    }

    /// The rendered diagnostics of a statement the composed grammar rejects.
    fn statement_errors(input: &str) -> String {
        let error =
            crate::statement::parse_statement(input).expect_err("this statement must be rejected");
        error
            .current_context()
            .diagnostics()
            .iter()
            .map(|diagnostic| diagnostic.message.clone())
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// The first diagnostic span and message of a rejected statement.
    fn first_diagnostic(input: &str) -> (std::ops::Range<usize>, String) {
        let error =
            crate::statement::parse_statement(input).expect_err("this statement must be rejected");
        let diagnostic = &error.current_context().diagnostics()[0];
        (diagnostic.span.clone(), diagnostic.message.clone())
    }

    #[test]
    fn pooled_client_requires_the_whole_pool_clause_in_the_declared_order() {
        assert!(
            statement_errors("CREATE POSTGRES CLIENT pg CONFIG { addr = 'postgresql://h/d' };")
                .contains("expected POOL SIZE")
        );
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg POOL SIZE MIN 2 CONFIG { addr = 'postgresql://h/d' };"
            )
            .contains("expected MAX")
        );
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg POOL SIZE MAX 8 MIN 2 CONFIG { addr = \
                 'postgresql://h/d' };"
            )
            .contains("expected MIN")
        );
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg MIN 2 MAX 8 CONFIG { addr = 'postgresql://h/d' };"
            )
            .contains("expected POOL SIZE")
        );
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg MOUNT dev_tls VERSION 1 POOL SIZE MIN 2 MAX 8 CONFIG { \
                 addr = 'postgresql://h/d' };"
            )
            .contains("expected POOL SIZE, found MOUNT")
        );
    }

    #[test]
    fn pooled_client_rejects_a_repeated_pool_clause() {
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg POOL SIZE MIN 2 MIN 3 MAX 8 CONFIG { addr = \
                 'postgresql://h/d' };"
            )
            .contains("expected MAX, found MIN")
        );
        assert!(
            statement_errors(
                "CREATE POSTGRES CLIENT pg POOL SIZE MIN 2 MAX 8 POOL SIZE MIN 3 MAX 9 CONFIG { \
                 addr = 'postgresql://h/d' };"
            )
            .contains("expected MOUNT | CONFIG, found POOL")
        );
    }

    #[test]
    fn pooled_client_rejects_a_maximum_of_zero() {
        assert!(
            statement_errors(
                "CREATE REDIS CLIENT rd POOL SIZE MIN 0 MAX 0 CONFIG { addr = 'redis://h:6379/0' \
                 };"
            )
            .contains("maximum pool size must be greater than zero")
        );
    }

    #[test]
    fn pooled_client_rejects_a_minimum_above_its_maximum() {
        assert!(
            statement_errors(
                "CREATE MYSQL CLIENT my POOL SIZE MIN 9 MAX 8 CONFIG { addr = 'mysql://h:3306/d' \
                 };"
            )
            .contains("minimum pool size 9 must not exceed maximum pool size 8")
        );
    }

    #[test]
    fn pooled_client_rejects_counts_outside_the_declared_range() {
        assert!(
            statement_errors(
                "CREATE MONGODB CLIENT mg POOL SIZE MIN 4294967296 MAX 8 CONFIG { addr = \
                 'mongodb://h:27017/d' };"
            )
            .contains("invalid integer '4294967296'; expected 0 through 4294967295")
        );
        assert!(
            statement_errors(
                "CREATE MONGODB CLIENT mg POOL SIZE MIN 2 MAX 4294967296 CONFIG { addr = \
                 'mongodb://h:27017/d' };"
            )
            .contains("invalid integer '4294967296'; expected 0 through 4294967295")
        );
    }

    #[test]
    fn pooled_client_rejects_fractional_and_negative_counts() {
        assert!(
            statement_errors(
                "CREATE REDIS CLIENT rd POOL SIZE MIN 1.5 MAX 4 CONFIG { addr = \
                 'redis://h:6379/0' };"
            )
            .contains("invalid integer '1.5'")
        );
        assert!(
            statement_errors(
                "CREATE REDIS CLIENT rd POOL SIZE MIN 1 MAX -4 CONFIG { addr = 'redis://h:6379/0' \
                 };"
            )
            .contains("expected max_pool_size, found -")
        );
    }

    #[test]
    fn pool_bounds_do_not_leak_into_client_types_without_a_pool() {
        assert!(
            statement_errors(
                "CREATE KAFKA CLIENT kafka_main POOL SIZE MIN 2 MAX 8 CONFIG { \
                 'bootstrap.servers' = '127.0.0.1:9092' };"
            )
            .contains("expected MOUNT | CONFIG, found POOL")
        );
    }

    #[test]
    fn completion_walks_the_pool_clause_only_for_pooled_client_types() {
        let after_type = "CREATE POSTGRES CLIENT pg ";
        let suggestions = crate::statement::suggest_statement(after_type, after_type.len());
        assert_eq!(suggestions, vec!["POOL SIZE".to_string()]);

        let after_clause_head = "CREATE POSTGRES CLIENT pg POOL SIZE ";
        let suggestions =
            crate::statement::suggest_statement(after_clause_head, after_clause_head.len());
        assert_eq!(suggestions, vec!["MIN".to_string()]);

        let after_minimum = "CREATE POSTGRES CLIENT pg POOL SIZE MIN 2 ";
        let suggestions = crate::statement::suggest_statement(after_minimum, after_minimum.len());
        assert_eq!(suggestions, vec!["MAX".to_string()]);

        let after_maximum = "CREATE POSTGRES CLIENT pg POOL SIZE MIN 2 MAX 8 ";
        let suggestions = crate::statement::suggest_statement(after_maximum, after_maximum.len());
        assert!(suggestions.contains(&"MOUNT".to_string()));
        assert!(suggestions.contains(&"CONFIG".to_string()));
        assert!(!suggestions.contains(&"POOL SIZE".to_string()));
        assert!(!suggestions.contains(&"MIN".to_string()));
        assert!(!suggestions.contains(&"MAX".to_string()));
    }

    #[test]
    fn completion_expects_a_count_after_each_pool_bound_keyword() {
        let after_min = "CREATE REDIS CLIENT rd POOL SIZE MIN ";
        let suggestions = crate::statement::suggest_statement(after_min, after_min.len());
        assert_eq!(suggestions, vec!["min_pool_size".to_string()]);

        let after_max = "CREATE REDIS CLIENT rd POOL SIZE MIN 1 MAX ";
        let suggestions = crate::statement::suggest_statement(after_max, after_max.len());
        assert_eq!(suggestions, vec!["max_pool_size".to_string()]);
    }

    #[test]
    fn completion_does_not_offer_pool_bounds_after_an_unpooled_client_type() {
        let after_type = "CREATE KAFKA CLIENT kafka_main ";
        let suggestions = crate::statement::suggest_statement(after_type, after_type.len());
        assert!(suggestions.contains(&"CONFIG".to_string()));
        assert!(!suggestions.contains(&"POOL SIZE".to_string()));
    }

    #[test]
    fn parses_client_mqtt_config() {
        let input = r#"
            CREATE MQTT CLIENT mqtt_main
              CONFIG {
                addr = 'mqtt://127.0.0.1:1883',
                client_id = 'nervix-mqtt'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_mqtt_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "mqtt_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[0].value, "mqtt://127.0.0.1:1883");
        assert_eq!(parsed.config.global[1].key, "client_id");
    }

    #[test]
    fn parses_client_prometheus_config() {
        let input = r#"
            CREATE PROMETHEUS CLIENT prom_main
              CONFIG {
                addr = 'http://127.0.0.1:9090',
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_prometheus_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "prom_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[0].value, "http://127.0.0.1:9090");
        assert_eq!(parsed.config.global[1].key, "timeout_ms");
    }

    #[test]
    fn parses_client_zeromq_config() {
        let input = r#"
            CREATE ZEROMQ CLIENT zmq_main
              CONFIG {
                addr = 'tcp://127.0.0.1:5555',
                bind = true
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_zeromq_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "zmq_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "addr");
        assert_eq!(parsed.config.global[1].value, "true");
    }

    #[test]
    fn parses_client_sqs_config() {
        let input = r#"
            CREATE SQS CLIENT sqs_main
              CONFIG {
                endpoint = 'http://127.0.0.1:9324',
                region = 'us-east-1'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_sqs_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "sqs_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "endpoint");
        assert_eq!(parsed.config.global[1].value, "us-east-1");
    }

    #[test]
    fn parses_client_websockets_config() {
        let input = r#"
            CREATE WEBSOCKETS CLIENT ws_main
              CONFIG {
                endpoint = 'wss://api.example.com/ws',
                ping_interval_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_websockets_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "ws_main");
        assert_eq!(parsed.config.global.len(), 2);
        assert_eq!(parsed.config.global[0].key, "endpoint");
        assert_eq!(parsed.config.global[0].value, "wss://api.example.com/ws");
        assert_eq!(parsed.config.global[1].key, "ping_interval_ms");
        assert_eq!(parsed.signaling_protocol, None);
    }

    #[test]
    fn parses_client_websockets_signaling_protocol() {
        let input = r#"
            CREATE WEBSOCKETS CLIENT ws_main
              WITH SIGNALING PROTOCOL binance_style
              CONFIG {
                endpoint = 'wss://api.example.com/ws'
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_websockets_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(
            parsed
                .signaling_protocol
                .as_ref()
                .map(nervix_models::SignalingProtocolName::as_str),
            Some("binance_style")
        );
    }

    #[test]
    fn parses_websocket_signaling_protocol_before_versioned_mount() {
        let input = "CREATE WEBSOCKETS CLIENT ws_main WITH SIGNALING PROTOCOL binance_style MOUNT \
                     ws_tls VERSION 2 CONFIG { endpoint = 'wss://api.example.com/ws' };";
        let tokens = to_tokens(input);
        let parsed = create_client_websockets_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        let mount = parsed.mount.as_ref().expect("mount is present");
        assert_eq!(mount.resource.as_str(), "ws_tls");
        assert_eq!(mount.version, RequestedResourceVersion::Number(2));
    }

    #[test]
    fn parses_client_nats_config() {
        let input = r#"
            CREATE NATS CLIENT nats_main
              CONFIG {
                addr = 'nats://127.0.0.1:4222', max_message_size = 1048576,
                timeout_ms = 5000
              };
        "#;

        let tokens = to_tokens(input);
        let parsed = create_client_nats_parser()
            .then_ignore(end())
            .parse(tokens.as_slice())
            .into_result()
            .expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "nats_main");
        assert_eq!(parsed.config.global.len(), 3);
        assert_eq!(parsed.config.global[0].value, "nats://127.0.0.1:4222");
        assert_eq!(parsed.config.global[1].value, "1048576");
        assert_eq!(parsed.config.global[2].value, "5000");
    }

    #[test]
    fn every_declared_unquoted_client_key_is_a_declared_lexer_token() {
        for connector in ConnectorKind::iter() {
            let Some(declaration) = ClientDeclaration::of(connector) else {
                continue;
            };
            for key in declaration.config.keys() {
                if key.written_form() != ClientConfigKeyWrittenForm::Keyword {
                    continue;
                }
                let iden = key.name.parse::<Identifier>().unwrap_or_else(|error| {
                    panic!(
                        "{connector} key '{}' is declared unquoted but missing from Identifier: \
                         {error}",
                        key.name
                    )
                });
                assert_eq!(
                    iden.as_ref().to_ascii_lowercase(),
                    key.name,
                    "Identifier serialization mismatch for {connector} key '{}'",
                    key.name
                );
            }
        }
    }

    #[test]
    fn client_setting_tokens_stay_usable_in_ordinary_name_and_expression_positions() {
        for name in [
            "timeout_ms",
            "addr",
            "region",
            "warehouse",
            "uri",
            "dsn",
            "token",
            "database",
            "username",
            "proxy",
            "bind",
            "framing",
            "compression",
            "path_style_access",
            "http2_stream_window_bytes",
            "tls_ca_file",
        ] {
            let schema_stmt = format!("CREATE SCHEMA {name} ({name} STRING);");
            crate::statement::parse_statement(&schema_stmt)
                .unwrap_or_else(|e| panic!("schema/field name '{name}' failed: {e:#}"));

            let junction_stmt = format!(
                "CREATE JUNCTION {name} FROM incoming UNPARAMETRIZED TO outgoing SET {name} = \
                 input.{name} FLUSH IMMEDIATE;"
            );
            crate::statement::parse_statement(&junction_stmt)
                .unwrap_or_else(|e| panic!("junction/SET/expression name '{name}' failed: {e:#}"));

            let bare_value_stmt = format!("CREATE HTTP CLIENT c CONFIG {{ endpoint = {name} }};");
            crate::statement::parse_statement(&bare_value_stmt)
                .unwrap_or_else(|e| panic!("bare-word config value '{name}' failed: {e:#}"));
        }
    }

    #[test]
    fn strict_client_refuses_all_four_invalid_key_classes_at_the_key() {
        // 1a. Unknown unquoted name (HTTP)
        let unknown = "CREATE HTTP CLIENT c CONFIG { timeout_sm = 5000 };";
        let (span, msg) = first_diagnostic(unknown);
        assert_eq!(&unknown[span], "timeout_sm");
        assert!(msg.contains("timeout_ms"), "{msg}");
        assert!(msg.contains("endpoint"), "{msg}");

        // 1b. Wrong letter case (HTTP)
        let upper = "CREATE HTTP CLIENT c CONFIG { TIMEOUT_MS = 5000 };";
        let (span, msg) = first_diagnostic(upper);
        assert_eq!(&upper[span], "TIMEOUT_MS");
        assert!(msg.contains("timeout_ms"), "{msg}");

        // 2. Key of another block (SYSLOG)
        let wrong_block = "CREATE SYSLOG CLIENT s CONFIG { protocol = 'tcp', addr = \
                           '127.0.0.1:514', max_message_size = 512 };";
        let (span, msg) = first_diagnostic(wrong_block);
        assert_eq!(&wrong_block[span], "max_message_size");
        assert!(
            msg.contains(
                "client config key 'max_message_size' belongs in INGESTOR, found in CONFIG"
            ),
            "{msg}"
        );

        // 3. Duplicate unquoted name (HTTP)
        let dup = "CREATE HTTP CLIENT c CONFIG { endpoint = 'http://a', endpoint = 'http://b' };";
        let (span, msg) = first_diagnostic(dup);
        let second = dup.rfind("endpoint").expect("second endpoint");
        assert_eq!(span, second..second + "endpoint".len());
        assert!(
            msg.contains("duplicate client config key 'endpoint'"),
            "{msg}"
        );

        // 4a. Previous quoted spelling of Nervix name (HTTP)
        let old_quoted = "CREATE HTTP CLIENT c CONFIG { 'endpoint' = 'http://a' };";
        let (span, msg) = first_diagnostic(old_quoted);
        assert_eq!(&old_quoted[span], "'endpoint'");
        assert!(msg.contains("without quotes"), "{msg}");

        // 4b. Arbitrary quoted key on strict client (MQTT)
        let strict_quoted = "CREATE MQTT CLIENT m CONFIG { 'custom.prop' = '1' };";
        let (span, msg) = first_diagnostic(strict_quoted);
        assert_eq!(&strict_quoted[span], "'custom.prop'");
        assert!(msg.contains("not accepted"), "{msg}");

        // 4c. Arbitrary non-secret quoted key on HTTP
        let http_quoted = "CREATE HTTP CLIENT c CONFIG { 'custom.prop' = '1' };";
        let (span, msg) = first_diagnostic(http_quoted);
        assert_eq!(&http_quoted[span], "'custom.prop'");
        assert!(msg.contains("secret.<name>"), "{msg}");

        // 4d. ALTER refuses the same four classes at the key
        let alter_old = "ALTER HTTP CLIENT c SET CONFIG { 'timeout_ms' = 1000 };";
        let (span, _) = first_diagnostic(alter_old);
        assert_eq!(&alter_old[span], "'timeout_ms'");

        let alter_wrong_block = "ALTER SYSLOG CLIENT s SET CONFIG { max_message_size = 512 };";
        let (span, msg) = first_diagnostic(alter_wrong_block);
        assert_eq!(&alter_wrong_block[span], "max_message_size");
        assert!(
            msg.contains("belongs in INGESTOR, found in CONFIG"),
            "{msg}"
        );

        let alter_dup = "ALTER HTTP CLIENT c SET CONFIG { timeout_ms = 1000, timeout_ms = 2000 };";
        let (span, msg) = first_diagnostic(alter_dup);
        let second = alter_dup.rfind("timeout_ms").expect("second timeout_ms");
        assert_eq!(span, second..second + "timeout_ms".len());
        assert!(
            msg.contains("duplicate client config key 'timeout_ms'"),
            "{msg}"
        );
    }

    #[test]
    fn mixed_client_and_kafka_enforce_written_forms_and_delegated_namespaces() {
        // S3 accepts unquoted Nervix + quoted s3.*/client.*, refuses old quoted Nervix & outside namespace
        let s3_ok = "CREATE S3 CLIENT lake CONFIG { region = 'us-east-1', 's3.sse.type' = 'kms', \
                     'client.retries' = '3' };";
        crate::statement::parse_statement(s3_ok).expect("mixed S3 client parses");

        let s3_old = "CREATE S3 CLIENT lake CONFIG { 'region' = 'us-east-1' };";
        let (span, msg) = first_diagnostic(s3_old);
        assert_eq!(&s3_old[span], "'region'");
        assert!(msg.contains("without quotes"), "{msg}");

        let s3_bad_ns = "CREATE S3 CLIENT lake CONFIG { 'gcs.project' = 'x' };";
        let (span, msg) = first_diagnostic(s3_bad_ns);
        assert_eq!(&s3_bad_ns[span], "'gcs.project'");
        assert!(msg.contains("s3.*"), "{msg}");

        // ICEBERG_REST refuses unquoted driver key (`token`), accepts `'token'` & `'oauth2-server-uri'`
        let ice_unquoted_driver = "CREATE ICEBERG_REST CLIENT cat CONFIG { token = 'abc' };";
        let (span, msg) = first_diagnostic(ice_unquoted_driver);
        assert_eq!(&ice_unquoted_driver[span], "token");
        assert!(msg.contains("'token'"), "{msg}");

        let ice_old_nervix = "CREATE ICEBERG_REST CLIENT cat CONFIG { 'uri' = 'http://x' };";
        let (span, _) = first_diagnostic(ice_old_nervix);
        assert_eq!(&ice_old_nervix[span], "'uri'");

        // KAFKA refuses unquoted keys and wrong-block declared driver keys at the key
        let kafka_unquoted = "CREATE KAFKA CLIENT k CONFIG { timeout_ms = 5000 };";
        let (span, msg) = first_diagnostic(kafka_unquoted);
        assert_eq!(&kafka_unquoted[span], "timeout_ms");
        assert!(msg.contains("'bootstrap.servers'"), "{msg}");

        let kafka_wrong_block = "CREATE KAFKA CLIENT k CONFIG { 'bootstrap.servers' = \
                                 '127.0.0.1:9092', 'fetch.max.bytes' = '1048576' };";
        let (span, msg) = first_diagnostic(kafka_wrong_block);
        assert_eq!(&kafka_wrong_block[span], "'fetch.max.bytes'");
        assert!(
            msg.contains(
                "client config key 'fetch.max.bytes' belongs in INGESTOR, found in CONFIG"
            ),
            "{msg}"
        );
    }

    #[test]
    fn completion_subtracts_written_keys_and_separates_unquoted_and_quoted_keys() {
        // Strict client: HTTP
        let p1 = "CREATE HTTP CLIENT c CONFIG { ";
        let s1 = crate::statement::suggest_statement(p1, p1.len());
        assert!(s1.contains(&"endpoint".to_string()), "{s1:?}");
        assert!(s1.contains(&"timeout_ms".to_string()), "{s1:?}");
        assert!(!s1.contains(&"\"endpoint\"".to_string()), "{s1:?}");
        assert!(!s1.contains(&"config_key".to_string()), "{s1:?}");

        let p2 = "CREATE HTTP CLIENT c CONFIG { endpoint = 'http://a', ";
        let s2 = crate::statement::suggest_statement(p2, p2.len());
        assert!(!s2.contains(&"endpoint".to_string()), "{s2:?}");
        assert!(s2.contains(&"timeout_ms".to_string()), "{s2:?}");

        // Mixed client: ICEBERG_REST
        let ice1 = "CREATE ICEBERG_REST CLIENT c CONFIG { ";
        let is1 = crate::statement::suggest_statement(ice1, ice1.len());
        assert!(is1.contains(&"uri".to_string()), "{is1:?}");
        assert!(is1.contains(&"warehouse".to_string()), "{is1:?}");
        assert!(is1.contains(&"\"scope\"".to_string()), "{is1:?}");
        assert!(
            is1.contains(&"\"oauth2-server-uri\"".to_string()),
            "{is1:?}"
        );
        assert!(!is1.contains(&"scope".to_string()), "{is1:?}");
        assert!(!is1.contains(&"\"uri\"".to_string()), "{is1:?}");

        let ice2 = "CREATE ICEBERG_REST CLIENT c CONFIG { uri = 'http://x', 'scope' = 's', ";
        let is2 = crate::statement::suggest_statement(ice2, ice2.len());
        assert!(!is2.contains(&"uri".to_string()), "{is2:?}");
        assert!(!is2.contains(&"\"scope\"".to_string()), "{is2:?}");
        assert!(is2.contains(&"warehouse".to_string()), "{is2:?}");

        // KAFKA: quoted driver keys only, subtracted once written
        let k1 = "CREATE KAFKA CLIENT k CONFIG { 'bootstrap.servers' = '127.0.0.1:9092', ";
        let ks1 = crate::statement::suggest_statement(k1, k1.len());
        assert!(
            !ks1.contains(&"\"bootstrap.servers\"".to_string()),
            "{ks1:?}"
        );
        assert!(ks1.contains(&"\"client.id\"".to_string()), "{ks1:?}");
        assert!(!ks1.contains(&"config_key".to_string()), "{ks1:?}");
    }
}
