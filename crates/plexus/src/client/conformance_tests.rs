//! Conformance tests generated from every client's declaration.
//!
//! Layer: test harness.
//!
//! - **Owns.** The client definitions each connector's declaration says the Plexus grammar
//!   accepts, refuses and completes: whether the client bounds a pool, its declared setting keys
//!   in each block, and the options it may or must write.
//! - **Depends on.** The connector vocabulary's client declarations and the composed statement
//!   grammar.
//! - **Must not know.** What a configuration key means to any connector.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU32};

use nervix_models::{
    AlterClientOperation, ClientConfigBlock, ClientConfigKey, ClientConfigKeyWrittenForm,
    ClientConfigNamespace, ClientDeclaration, ClientPooling, ConnectorKind, OptionPresence,
    Statement,
};
use strum::IntoEnumIterator as _;

use crate::conformance_support::{assert_offers_exactly, created_model, refused};

/// The pool bounds a generated statement of a pooled client writes.
const POOL: &str = "POOL SIZE MIN 1 MAX 4";

/// Every connector a client Model configures, with what its clients declare.
fn every_client() -> Vec<(ConnectorKind, ClientDeclaration)> {
    let mut clients = Vec::new();
    for connector in ConnectorKind::iter() {
        if let Some(declaration) = ClientDeclaration::of(connector) {
            clients.push((connector, declaration));
        }
    }
    clients
}

/// How `key` is written in Plexus syntax according to its connector declaration.
fn written_key(key: &ClientConfigKey) -> String {
    match key.written_form() {
        ClientConfigKeyWrittenForm::Keyword => key.name.to_owned(),
        ClientConfigKeyWrittenForm::Quoted => format!("'{}'", key.name),
    }
}

/// How completion offers `key` according to its connector declaration.
fn suggested_key(key: &ClientConfigKey) -> String {
    match key.written_form() {
        ClientConfigKeyWrittenForm::Keyword => key.name.to_owned(),
        ClientConfigKeyWrittenForm::Quoted => format!("\"{}\"", key.name),
    }
}

/// One valid `key = 'value'` entry for `block` of `declaration`, derived from its declaration.
fn sample_entry(declaration: ClientDeclaration, block: ClientConfigBlock) -> Option<String> {
    if let Some(key) = declaration
        .config
        .keys()
        .iter()
        .find(|key| key.block == block)
    {
        return Some(format!("{} = 'value'", written_key(key)));
    }
    if block != ClientConfigBlock::Query
        && let Some(namespace) = declaration.config.namespaces().first()
    {
        return match namespace {
            ClientConfigNamespace::All => Some("'driver.option' = 'value'".to_owned()),
            ClientConfigNamespace::Prefix(prefix) => Some(format!("'{prefix}option' = 'value'")),
        };
    }
    None
}

/// A client definition of `connector` writing `between` after its name and one declared `CONFIG`
/// entry.
fn statement(connector: ConnectorKind, declaration: ClientDeclaration, between: &[&str]) -> String {
    let mut words = vec![format!("CREATE {} CLIENT generated", connector.keyword())];
    for written in between {
        words.push((*written).to_owned());
    }
    let entry = sample_entry(declaration, ClientConfigBlock::Global)
        .expect("every client declares at least one CONFIG key");
    words.push(format!("CONFIG {{{entry}}};"));
    words.join(" ")
}

/// One example of every option a statement of `declaration`'s client has to write, apart from
/// `except`.
fn required_options(declaration: ClientDeclaration, except: Option<&str>) -> Vec<&'static str> {
    let mut written = Vec::new();
    for option in declaration.options {
        if !option.is_required() || except == Some(option.keywords) {
            continue;
        }
        let example = option
            .examples()
            .into_iter()
            .next()
            .expect("every option declares an example");
        written.push(example);
    }
    written
}

/// What every statement of `declaration`'s client writes between its name and its settings: the
/// bounds of its pool, and each option it has to write.
fn required_clauses(declaration: ClientDeclaration) -> Vec<&'static str> {
    let mut written = match declaration.pooling {
        ClientPooling::Pooled => vec![POOL],
        ClientPooling::Unpooled => Vec::new(),
    };
    written.extend(required_options(declaration, None));
    written
}

#[test]
fn every_client_parses_into_the_connector_it_configures_and_round_trips() {
    for (connector, declaration) in every_client() {
        let text = statement(connector, declaration, &required_clauses(declaration));
        let Some(model) = created_model(&text) else {
            panic!("the grammar refuses what {connector} declares: {text}");
        };
        assert_eq!(model.connector_kind(), Some(connector), "{text}");
        let canonical = model
            .to_canonical_plexus()
            .expect("every client renders to canonical Plexus");
        assert_eq!(created_model(&canonical), Some(model), "{canonical}");
    }
}

#[test]
fn client_usage_blocks_round_trip_as_sibling_clauses() {
    for (connector, declaration) in every_client() {
        let base = statement(connector, declaration, &required_clauses(declaration));
        let base = base.trim_end_matches(';');
        let mut text = base.to_owned();
        let mut expected_entries = Vec::new();
        for block in [
            ClientConfigBlock::Ingestor,
            ClientConfigBlock::Emitter,
            ClientConfigBlock::Query,
        ] {
            if !declaration.config.supports_block(block) {
                continue;
            }
            if let Some(entry) = sample_entry(declaration, block) {
                text.push_str(&format!(" {} {{{entry}}}", block.keyword()));
                expected_entries.push((block, entry));
            }
        }
        text.push(';');
        let model = created_model(&text).expect("declared sibling client blocks parse");
        let canonical = model.to_canonical_plexus().expect("client blocks render");
        assert_eq!(created_model(&canonical), Some(model), "{canonical}");
        for (block, entry) in expected_entries {
            assert!(
                canonical.contains(&format!("{} {{", block.keyword())),
                "{canonical}"
            );
            assert!(canonical.contains(&entry), "{canonical}");
        }
        assert!(refused(&format!("{base} INGESTOR {{}} INGESTOR {{}};")));
    }
    assert!(refused(
        "CREATE KAFKA CLIENT broker CONFIG { INGESTOR {'a' = 'b'} };"
    ));
}

#[test]
fn kafka_completion_keeps_shared_receive_and_send_keys_in_their_blocks() {
    let complete_config = "CREATE KAFKA CLIENT broker CONFIG {} ";
    assert_eq!(
        crate::statement::suggest_statement(complete_config, complete_config.len()),
        [";", "EMITTER", "INGESTOR", "LABELS"],
    );
    for (block, offered, other) in [
        (
            "CONFIG",
            "receive.message.max.bytes",
            ["fetch.max.bytes", "queue.buffering.max.kbytes"],
        ),
        (
            "INGESTOR",
            "fetch.max.bytes",
            ["receive.message.max.bytes", "queue.buffering.max.kbytes"],
        ),
        (
            "EMITTER",
            "queue.buffering.max.kbytes",
            ["receive.message.max.bytes", "fetch.max.bytes"],
        ),
    ] {
        let prefix = if block == "CONFIG" {
            "CREATE KAFKA CLIENT broker CONFIG { ".to_string()
        } else {
            format!("CREATE KAFKA CLIENT broker CONFIG {{}} {block} {{ ")
        };
        let suggestions = crate::statement::suggest_statement(&prefix, prefix.len());
        assert!(
            suggestions.contains(&format!("\"{offered}\"")),
            "{prefix}: {suggestions:?}"
        );
        for key in other {
            assert!(
                !suggestions.contains(&format!("\"{key}\"")),
                "{prefix}: {suggestions:?}"
            );
        }
    }
}

#[test]
fn every_declared_client_accepts_the_common_metadata_tail() {
    for (connector, declaration) in every_client() {
        let text = statement(connector, declaration, &required_clauses(declaration));
        crate::conformance_support::assert_entity_labels_tail(&text);
    }
}

#[test]
fn every_client_head_is_offered_as_one_composed_phrase() {
    for prefix in ["CREATE ", "CREATE IF NOT EXISTS "] {
        let suggestions = crate::statement::suggest_statement(prefix, prefix.len());
        for (connector, _) in every_client() {
            let head = format!("{} CLIENT", connector.keyword());
            assert!(
                suggestions.contains(&head),
                "{prefix} offers {head}: {suggestions:?}"
            );
        }
    }
}

#[test]
fn config_completion_offers_exactly_the_selected_clients_declared_keys() {
    for (connector, declaration) in every_client() {
        let clauses = required_clauses(declaration).join(" ");
        let prefix = format!("CREATE {connector} CLIENT generated {clauses} CONFIG {{");
        let suggestions = crate::statement::suggest_statement(&prefix, prefix.len());
        let mut expected: Vec<String> = declaration
            .config
            .keys()
            .iter()
            .filter(|key| key.block == ClientConfigBlock::Global)
            .map(suggested_key)
            .collect();
        expected.push("}".to_owned());
        expected.sort();
        assert_eq!(suggestions, expected, "{connector} CONFIG completion");

        // Writing the first key subtracts it from the next completion set.
        if let Some(first) = declaration
            .config
            .keys()
            .iter()
            .find(|key| key.block == ClientConfigBlock::Global)
        {
            let after_first = format!("{prefix} {} = 'v', ", written_key(first));
            let remaining = crate::statement::suggest_statement(&after_first, after_first.len());
            assert!(
                !remaining.contains(&suggested_key(first)),
                "{connector} kept offering already-written key {}: {remaining:?}",
                first.name
            );
        }

        let outside = "CREATE RELAY generated ";
        let outside = crate::statement::suggest_statement(outside, outside.len());
        for key in declaration.config.keys() {
            assert!(
                !outside.contains(&suggested_key(key)),
                "client key {} leaked into relay grammar",
                key.name
            );
        }
    }
}

#[test]
fn every_client_head_is_case_insensitive_and_keeps_the_create_guard() {
    for (connector, declaration) in every_client() {
        let text = statement(connector, declaration, &required_clauses(declaration));
        let guarded = text
            .to_ascii_lowercase()
            .replacen("create ", "cReAtE iF NoT eXiStS ", 1);
        let Ok(Statement::Create(create)) = crate::statement::parse_statement(&guarded) else {
            panic!("the composed grammar refuses a guarded client: {guarded}");
        };
        assert!(create.if_not_exists, "{guarded}");
        assert_eq!(create.body.connector_kind(), Some(connector), "{guarded}");
        assert_eq!(Some(*create.body), created_model(&text), "{guarded}");
    }
}

#[test]
fn a_pool_is_written_exactly_where_the_client_declares_one() {
    for (connector, declaration) in every_client() {
        let mut between = match declaration.pooling {
            ClientPooling::Pooled => Vec::new(),
            ClientPooling::Unpooled => vec![POOL],
        };
        between.extend(required_options(declaration, None));
        let text = statement(connector, declaration, &between);
        assert!(
            refused(&text),
            "the grammar accepts a {connector} client whose pool contradicts its declaration: \
             {text}"
        );
    }
}

#[test]
fn a_required_option_cannot_be_left_out() {
    for (connector, declaration) in every_client() {
        for option in declaration.options {
            if !option.is_required() {
                continue;
            }
            let mut between = match declaration.pooling {
                ClientPooling::Pooled => vec![POOL],
                ClientPooling::Unpooled => Vec::new(),
            };
            between.extend(required_options(declaration, Some(option.keywords)));
            let text = statement(connector, declaration, &between);
            assert!(
                refused(&text),
                "{connector} requires {}: {text}",
                option.keywords
            );
        }
    }
}

#[test]
fn every_declared_option_parses_and_no_other_does() {
    let mut examples: BTreeMap<&'static str, Vec<&'static str>> = BTreeMap::new();
    for (_, declaration) in every_client() {
        for option in declaration.options {
            examples
                .entry(option.keywords)
                .or_default()
                .extend(option.examples());
        }
    }
    for (connector, declaration) in every_client() {
        for (keywords, written) in &examples {
            let declared = declaration
                .options
                .iter()
                .any(|option| option.keywords == *keywords);
            for example in written {
                let mut between = match declaration.pooling {
                    ClientPooling::Pooled => vec![POOL],
                    ClientPooling::Unpooled => Vec::new(),
                };
                between.extend(required_options(declaration, Some(keywords)));
                between.push(example);
                let text = statement(connector, declaration, &between);
                if declared {
                    assert!(created_model(&text).is_some(), "{text}");
                } else {
                    assert!(refused(&text), "{connector} declares no {keywords}: {text}");
                }
            }
        }
    }
}

#[test]
fn completion_after_the_client_name_offers_exactly_its_declared_clauses() {
    for (connector, declaration) in every_client() {
        let prefix = format!("CREATE {} CLIENT generated ", connector.keyword());
        let entry = sample_entry(declaration, ClientConfigBlock::Global)
            .expect("every client declares at least one CONFIG key");
        let settings = [
            "MOUNT certificates".to_owned(),
            format!("CONFIG {{{entry}}}"),
        ];

        // Whatever a statement has to write comes first, and nothing else is offered before it.
        let required = required_clauses(declaration);
        if let Some(first) = required.first() {
            assert_offers_exactly(&prefix, &[first]);
            let written = format!("{prefix}{} ", required.join(" "));
            let continuations: Vec<&str> = settings.iter().map(String::as_str).collect();
            assert_offers_exactly(&written, &continuations);
            continue;
        }

        let mut continuations = Vec::new();
        for option in declaration.options {
            continuations.extend(option.examples());
        }
        for written in &settings {
            continuations.push(written.as_str());
        }
        assert_offers_exactly(&prefix, &continuations);
    }
}

#[test]
fn request_limit_round_trips_and_rejects_counts_outside_its_range() {
    let mut limited = 0;
    for (connector, declaration) in every_client() {
        if !declaration.supports_request_limit() {
            continue;
        }
        limited += 1;
        let text = statement(connector, declaration, &["MAX REQUESTS 4294967295"]);
        let model = created_model(&text).expect("the maximum count is valid");
        assert_eq!(model.client_max_requests(), Some(NonZeroU32::MAX));
        let canonical = model
            .to_canonical_plexus()
            .expect("the client has canonical text");
        assert_eq!(created_model(&canonical), Some(model));

        let omitted = statement(connector, declaration, &[]);
        assert_eq!(
            refused(&omitted),
            declaration.request_limit() == Some(OptionPresence::Required)
        );
        for invalid in ["MAX REQUESTS 0", "MAX REQUESTS 4294967296"] {
            assert!(
                refused(&statement(connector, declaration, &[invalid])),
                "{invalid}"
            );
        }
    }
    assert!(limited > 0, "some connector declares a request limit");
}

#[test]
fn alter_client_heads_are_offered_and_connector_less_alter_is_refused() {
    let suggestions = crate::statement::suggest_statement("ALTER ", "ALTER ".len());
    for (connector, _) in every_client() {
        let head = format!("{} CLIENT", connector.keyword());
        assert!(
            suggestions.contains(&head),
            "ALTER should offer {head}: {suggestions:?}"
        );
    }
    assert!(refused(
        "ALTER CLIENT destination SET CONFIG { endpoint = 'http://x' };"
    ));
    assert!(refused("ALTER CLIENT destination SET MAX REQUESTS 2;"));
}

#[test]
fn every_declared_client_alters_and_completes_only_its_declared_blocks_keys_and_options() {
    for (connector, declaration) in every_client() {
        let keyword = connector.keyword();
        let prefix = format!("ALTER {keyword} CLIENT destination ");
        let mut expected_continuations = Vec::new();
        for block in ClientConfigBlock::ALL {
            if declaration.config.supports_block(block) {
                let entry = sample_entry(declaration, block)
                    .expect("supported block accepts a declared or delegated key");
                expected_continuations.push(format!("SET {} {{{entry}}}", block.keyword()));
            }
        }
        if declaration.supports_request_limit() {
            expected_continuations.push("SET MAX REQUESTS 2".to_owned());
        }
        let continuation_refs: Vec<&str> =
            expected_continuations.iter().map(String::as_str).collect();
        assert_offers_exactly(&prefix, &continuation_refs);

        let global_entry = sample_entry(declaration, ClientConfigBlock::Global)
            .expect("every client declares at least one CONFIG key");
        let patch = format!("ALTER {keyword} CLIENT destination SET CONFIG {{{global_entry}}};");
        let Ok(Statement::AlterClient(settings)) = crate::statement::parse_statement(&patch) else {
            panic!("client configuration can be altered: {patch}");
        };
        assert_eq!(settings.connector, connector, "{patch}");
        assert!(matches!(
            settings.operation,
            AlterClientOperation::SetConfig(_)
        ));
        let canonical = Statement::AlterClient(settings.clone())
            .to_canonical_plexus()
            .expect("altered client has canonical text");
        assert_eq!(
            crate::statement::parse_statement(&canonical).expect("canonical alter reparses"),
            Statement::AlterClient(settings),
            "{canonical}"
        );

        let max_requests = format!("ALTER {keyword} CLIENT destination SET MAX REQUESTS 2;");
        if declaration.supports_request_limit() {
            let Ok(Statement::AlterClient(limit)) =
                crate::statement::parse_statement(&max_requests)
            else {
                panic!("request-limited client accepts SET MAX REQUESTS: {max_requests}");
            };
            assert_eq!(limit.connector, connector, "{max_requests}");
            assert!(matches!(
                limit.operation,
                AlterClientOperation::SetMaxRequests(maximum) if maximum.get() == 2
            ));
            let canonical = Statement::AlterClient(limit.clone())
                .to_canonical_plexus()
                .expect("request limit alter has canonical text");
            assert_eq!(
                crate::statement::parse_statement(&canonical)
                    .expect("canonical request limit alter reparses"),
                Statement::AlterClient(limit),
                "{canonical}"
            );
            assert!(refused(&format!(
                "ALTER {keyword} CLIENT destination SET MAX REQUESTS 0;"
            )));
        } else {
            let error = crate::statement::parse_statement(&max_requests)
                .expect_err("SET MAX REQUESTS must be a syntax error without a request limit");
            let rendered = format!("{error:#}");
            assert!(
                rendered.contains("MAX"),
                "syntax error should point at MAX for {connector}, got: {rendered}"
            );
        }

        for block in ClientConfigBlock::ALL {
            if !declaration.config.supports_block(block) {
                continue;
            }
            let block_prefix = format!(
                "ALTER {keyword} CLIENT destination SET {} {{ ",
                block.keyword()
            );
            let suggestions =
                crate::statement::suggest_statement(&block_prefix, block_prefix.len());
            let mut expected: Vec<String> = declaration
                .config
                .keys()
                .iter()
                .filter(|key| key.block == block)
                .map(suggested_key)
                .collect();
            if expected.is_empty() && block != ClientConfigBlock::Query {
                for namespace in declaration.config.namespaces() {
                    let label = match namespace {
                        ClientConfigNamespace::All => "config_key",
                        ClientConfigNamespace::Prefix("s3.") => "s3_config_key",
                        ClientConfigNamespace::Prefix("client.") => "client_config_key",
                        ClientConfigNamespace::Prefix("gcs.") => "gcs_config_key",
                        ClientConfigNamespace::Prefix("adls.") => "adls_config_key",
                        ClientConfigNamespace::Prefix("header.") => "header_config_key",
                        ClientConfigNamespace::Prefix(_) => "config_key",
                    };
                    expected.push(label.to_owned());
                }
            }
            expected.sort();
            expected.dedup();
            assert_eq!(
                suggestions, expected,
                "ALTER {connector} {block} completion"
            );
        }
    }
}
