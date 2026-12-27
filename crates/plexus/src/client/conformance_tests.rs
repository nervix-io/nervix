//! Conformance tests generated from every client's declaration.
//!
//! Layer: test harness.
//!
//! - **Owns.** The client definitions each connector's declaration says the Plexus grammar
//!   accepts, refuses and completes: whether the client bounds a pool, and the options it writes.
//! - **Depends on.** The connector vocabulary's client declarations and the composed statement
//!   grammar.
//! - **Must not know.** What a configuration key means to any connector.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU32};

use nervix_models::{
    AlterClientOperation, ClientConfigBlock, ClientDeclaration, ClientPooling, ConnectorKind,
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

/// A client definition of `connector` writing `between` after its name.
fn statement(connector: ConnectorKind, between: &[&str]) -> String {
    let mut words = vec![format!("CREATE {} CLIENT generated", connector.keyword())];
    for written in between {
        words.push((*written).to_owned());
    }
    words.push("CONFIG {'key' = 'value'};".to_owned());
    words.join(" ")
}

/// What a statement of a client with `pooling` writes after its name before anything else.
fn pool_bounds(pooling: ClientPooling) -> Vec<&'static str> {
    match pooling {
        ClientPooling::Pooled => vec![POOL],
        ClientPooling::Unpooled => Vec::new(),
    }
}

#[test]
fn every_client_parses_into_the_connector_it_configures() {
    for (connector, declaration) in every_client() {
        let text = statement(connector, &pool_bounds(declaration.pooling));
        let Some(model) = created_model(&text) else {
            panic!("the grammar refuses what {connector} declares: {text}");
        };
        assert_eq!(model.connector_kind(), Some(connector), "{text}");
    }
}

#[test]
fn client_usage_blocks_round_trip_as_sibling_clauses() {
    for (connector, declaration) in every_client() {
        let base = statement(connector, &pool_bounds(declaration.pooling));
        let base = base.trim_end_matches(';');
        let text = format!(
            "{base} INGESTOR {{'receive' = 'one'}} EMITTER {{'send' = 'two'}} QUERY {{'read' = \
             'three'}};"
        );
        let model = created_model(&text).expect("sibling client blocks parse");
        let canonical = model.to_canonical_plexus().expect("client blocks render");
        assert_eq!(created_model(&canonical), Some(model), "{canonical}");
        assert!(canonical.contains("INGESTOR {"));
        assert!(canonical.contains("'receive' = 'one'"));
        assert!(canonical.contains("EMITTER {"));
        assert!(canonical.contains("'send' = 'two'"));
        assert!(canonical.contains("QUERY {"));
        assert!(canonical.contains("'read' = 'three'"));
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
        let text = statement(connector, &pool_bounds(declaration.pooling));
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
fn config_completion_offers_the_selected_clients_declared_keys() {
    for (connector, declaration) in every_client() {
        let pool = pool_bounds(declaration.pooling).join(" ");
        let prefix = format!("CREATE {connector} CLIENT generated {pool} CONFIG {{");
        let suggestions = crate::statement::suggest_statement(&prefix, prefix.len());
        for key in declaration.config.keys() {
            assert_eq!(
                suggestions.contains(&format!("\"{}\"", key.name)),
                key.block == ClientConfigBlock::Global,
                "{connector} key {}: {suggestions:?}",
                key.name
            );
        }
        for (_, other) in every_client() {
            for key in other.config.keys() {
                if declaration.config.key(key.name).is_none() {
                    assert!(
                        !suggestions.contains(&format!("\"{}\"", key.name)),
                        "another connector's key leaked into {connector}: {}",
                        key.name
                    );
                }
            }
        }
        let outside = "CREATE RELAY generated ";
        let outside = crate::statement::suggest_statement(outside, outside.len());
        for key in declaration.config.keys() {
            assert!(
                !outside.contains(&format!("\"{}\"", key.name)),
                "client key leaked into relay grammar"
            );
        }
    }
}

#[test]
fn every_client_head_is_case_insensitive_and_keeps_the_create_guard() {
    for (connector, declaration) in every_client() {
        let text = statement(connector, &pool_bounds(declaration.pooling));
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
        let text = match declaration.pooling {
            ClientPooling::Pooled => statement(connector, &[]),
            ClientPooling::Unpooled => statement(connector, &[POOL]),
        };
        assert!(
            refused(&text),
            "the grammar accepts a {connector} client whose pool contradicts its declaration: \
             {text}"
        );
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
        let pool = pool_bounds(declaration.pooling);
        for (keywords, written) in &examples {
            let declared = declaration
                .options
                .iter()
                .any(|option| option.keywords == *keywords);
            for example in written {
                let mut between = pool.clone();
                between.push(example);
                let text = statement(connector, &between);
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
        let mut continuations = Vec::new();
        match declaration.pooling {
            ClientPooling::Pooled => continuations.push(POOL),
            ClientPooling::Unpooled => {
                for option in declaration.options {
                    continuations.extend(option.examples());
                }
                continuations.push("MOUNT certificates");
                continuations.push("CONFIG {'key' = 'value'}");
            }
        }
        assert_offers_exactly(&prefix, &continuations);
    }
}

#[test]
fn request_limit_round_trips_and_rejects_counts_outside_its_range() {
    for connector in [ConnectorKind::Http, ConnectorKind::ClickHouse] {
        let text = statement(connector, &["MAX REQUESTS 4294967295"]);
        let model = created_model(&text).expect("the maximum count is valid");
        assert_eq!(model.client_max_requests(), Some(NonZeroU32::MAX));
        let canonical = model
            .to_canonical_plexus()
            .expect("the client has canonical text");
        assert_eq!(created_model(&canonical), Some(model));

        for invalid in ["MAX REQUESTS 0", "MAX REQUESTS 4294967296"] {
            assert!(refused(&statement(connector, &[invalid])), "{invalid}");
        }
    }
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
        "ALTER CLIENT destination SET CONFIG {'key' = 'value'};"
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
                expected_continuations.push(format!("SET {} {{'key' = 'value'}}", block.keyword()));
            }
        }
        if declaration.supports_request_limit() {
            expected_continuations.push("SET MAX REQUESTS 2".to_owned());
        }
        let continuation_refs: Vec<&str> =
            expected_continuations.iter().map(String::as_str).collect();
        assert_offers_exactly(&prefix, &continuation_refs);

        let patch = format!("ALTER {keyword} CLIENT destination SET CONFIG {{'key' = 'value'}};");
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
            for key in declaration.config.keys() {
                assert_eq!(
                    suggestions.contains(&format!("\"{}\"", key.name)),
                    key.block == block,
                    "{connector} {block} key {}: {suggestions:?}",
                    key.name
                );
            }
            for (_, other) in every_client() {
                for key in other.config.keys() {
                    if !declaration
                        .config
                        .keys()
                        .iter()
                        .any(|declared| declared.block == block && declared.name == key.name)
                    {
                        assert!(
                            !suggestions.contains(&format!("\"{}\"", key.name)),
                            "another connector's or block's key leaked into {connector} {block}: \
                             {}",
                            key.name
                        );
                    }
                }
            }
        }
    }
}
