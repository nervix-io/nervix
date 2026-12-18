//! Regression evidence for Nervix model-mutation commands.
//!
//! Layer: test harness.
//!
//! - **Owns.** Command results, exact replay and committed model-mutation regressions.
//! - **Depends on.** The session adapter, test clusters, typed Models and Plexus parsing.
//! - **Must not know.** Listener framing or connector transport internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use nervix_client_wire::CommandRequest;
use nervix_models::{
    AckMode, CreateDeduplicator, CreateEmitter, CreateJunction, CreateRelay, CreateSchema,
    DomainName, Model, ModelName, Statement, TransactionLifecycle, TransactionPosition,
};

use super::super::{
    subscription::SessionSubscriptions,
    test_fixtures::{
        TestService, build_test_service, command_transaction_state, create_test_domain, named,
        test_command_request, test_execution_reference,
    },
};

#[nervix_primitives::test]
async fn entity_label_commands_apply_and_inspect_the_candidate_without_queueing_the_read() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    let completed = nervix_primitives::time::timeout(std::time::Duration::from_secs(20), async {
        for query in [
            "CREATE SCHEMA labelled ( value U32 ) LABELS { 'owner' = 'Operations', 'empty' = '' };",
            "SET LABELS ON SCHEMA labelled { 'owner' = 'Platform', 'region' = 'east' };",
            "SET LABELS ON SCHEMA labelled { 'region' DROP, 'absent' DROP };",
        ] {
            let result = service
                .test_command(test_command_request(query, "default"), &mut subscriptions)
                .await;
            assert!(result.succeeded(), "{query}: {}", result.message);
        }
        let committed = service
            .test_command(
                test_command_request("SHOW LABELS ON SCHEMA labelled;", "default"),
                &mut subscriptions,
            )
            .await
            .entity_labels
            .expect("the applied metadata read has a typed capture");
        assert_eq!(committed.labels().get("owner"), Some("Platform"));
        assert_eq!(committed.labels().get("empty"), Some(""));
        assert_eq!(committed.labels().get("region"), None);
        for (query, position) in [
            ("BEGIN;", None),
            (
                "SET LABELS ON SCHEMA labelled { 'owner' = 'Staged' };",
                Some(0),
            ),
        ] {
            let result = service
                .test_command(
                    CommandRequest {
                        expected_transaction_position: position.map(TransactionPosition::new),
                        ..test_command_request(query, "default")
                    },
                    &mut subscriptions,
                )
                .await;
            assert!(result.succeeded(), "{query}: {}", result.message);
        }
        let staged = service
            .test_command(
                test_command_request("SHOW LABELS ON SCHEMA labelled;", "default"),
                &mut subscriptions,
            )
            .await;
        assert!(staged.succeeded(), "{}", staged.message);
        let staged = staged
            .entity_labels
            .expect("the candidate read stays typed");
        let nervix_models::EntityLabelView::Staged { preview } = staged.view() else {
            panic!("the attached transaction reads its candidate view");
        };
        assert_eq!(preview.position, nervix_models::TransactionPosition::new(1));
        assert_eq!(staged.labels().get("owner"), Some("Staged"));
        let reverted = service
            .test_command(
                CommandRequest {
                    expected_transaction_position: Some(TransactionPosition::new(1)),
                    ..test_command_request("REVERT;", "default")
                },
                &mut subscriptions,
            )
            .await;
        assert!(reverted.succeeded(), "{}", reverted.message);
        assert_eq!(committed.labels().get("owner"), Some("Platform"));
    })
    .await;
    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
    completed.expect("metadata edits and candidate reads finish without a blocked command");
}

#[nervix_primitives::test]
async fn process_command_create_if_not_exists_returns_already_existed_for_models() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    let first = service
        .test_command(
            test_command_request(
                "CREATE IF NOT EXISTS SCHEMA notification ( user_id U32 );",
                "default",
            ),
            &mut subscriptions,
        )
        .await;
    assert!(first.succeeded());
    assert!(!first.found_existing());

    let duplicate = service
        .test_command(
            test_command_request(
                "CREATE IF NOT EXISTS SCHEMA notification ( user_id U32 );",
                "default",
            ),
            &mut subscriptions,
        )
        .await;
    assert!(duplicate.succeeded());
    assert!(duplicate.found_existing());
    assert!(duplicate.message.contains("already exists"));

    let schema = registry
        .get::<CreateSchema>(
            &DomainName::parse("default").expect("valid domain"),
            named::<ModelName>("notification"),
        )
        .expect("registry get should succeed")
        .expect("schema should exist");
    assert_eq!(schema.fields.len(), 1);
    assert_eq!(schema.fields[0].name.as_str(), "user_id");

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn persistent_model_command_replays_one_terminal_result_for_its_reference() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    let reference = test_execution_reference();
    let request = CommandRequest {
        execution_reference: reference.clone(),
        ..test_command_request("CREATE SCHEMA retained_result ( user_id U32 );", "default")
    };

    let first = service
        .test_command(request.clone(), &mut subscriptions)
        .await;
    assert!(first.succeeded(), "{first:?}");
    let replay = service.test_command(request, &mut subscriptions).await;
    assert_eq!(replay, first);

    let changed = service
        .test_command(
            CommandRequest {
                execution_reference: reference,
                ..test_command_request("CREATE SCHEMA retained_result ( user_id U64 );", "default")
            },
            &mut subscriptions,
        )
        .await;
    assert!(!changed.succeeded());
    assert!(changed.message.contains("conflicts by content"));
    assert_eq!(
        service.inner.consensus.current_transactions().await.len(),
        1
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_rejects_implicit_semicolon_batch() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let mut subscriptions = SessionSubscriptions::new();

    let result = service
        .test_command(
            test_command_request(
                "CREATE DOMAIN prod; CREATE SCHEMA notification ( user_id U32 )",
                "prod",
            ),
            &mut subscriptions,
        )
        .await;

    assert!(!result.succeeded());
    assert_eq!(result.message, "multiple commands require BEGIN");
    assert_eq!(command_transaction_state(&result), None);
    assert!(
        registry
            .get::<CreateSchema>(
                &DomainName::parse("prod").expect("valid domain"),
                named::<ModelName>("notification"),
            )
            .expect("registry get should succeed")
            .is_none(),
        "implicit batch must not create later models"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_batch_returns_prior_successes_before_error() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    create_test_domain(&service.inner.consensus, "prod").await;
    let mut subscriptions = SessionSubscriptions::new();

    let result = service
        .test_command(
            test_command_request(
                "BEGIN; CREATE SCHEMA duplicated ( user_id U32 ); CREATE SCHEMA duplicated ( \
                 user_id U32 ); COMMIT",
                "prod",
            ),
            &mut subscriptions,
        )
        .await;

    assert!(!result.succeeded());
    assert_eq!(
        command_transaction_state(&result),
        Some(TransactionLifecycle::Open)
    );
    assert!(result.message.contains("transaction started"));
    assert!(result.message.contains("already exists"));
    assert!(
        registry
            .get::<CreateSchema>(
                &DomainName::parse("prod").expect("valid domain"),
                named::<ModelName>("duplicated"),
            )
            .expect("registry get should succeed")
            .is_none(),
        "queue preflight failure must not execute the admitted prefix"
    );
    let transaction = service
        .inner
        .consensus
        .current_transaction(
            subscriptions
                .transaction_id()
                .expect("failed queue preflight must leave the transaction attached"),
        )
        .await
        .expect("open transaction must remain replicated");
    assert_eq!(transaction.pending_statement_count(), 1);

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_model_create_batch_is_atomic_on_registry_failure() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    create_test_domain(&service.inner.consensus, "prod").await;
    let mut subscriptions = SessionSubscriptions::new();

    let result = service
        .test_command(
            test_command_request(
                "BEGIN; CREATE RELAY notifications SCHEMA missing_schema UNPARAMETRIZED; CREATE \
                 SCHEMA notification ( user_id U32 ); COMMIT",
                "prod",
            ),
            &mut subscriptions,
        )
        .await;

    assert!(!result.succeeded());
    assert!(matches!(
        command_transaction_state(&result),
        Some(TransactionLifecycle::Failed { .. })
    ));

    let domain = DomainName::parse("prod").expect("valid domain");
    let relay = registry
        .get::<CreateRelay>(&domain, named::<ModelName>("notifications"))
        .expect("registry get should succeed");
    assert!(relay.is_none(), "failed model batch must not persist relay");
    let schema = registry
        .get::<CreateSchema>(&domain, named::<ModelName>("notification"))
        .expect("registry get should succeed");
    assert!(
        schema.is_none(),
        "failed model batch must not persist schema"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_preserves_detached_deduplicator_and_emitter_modes() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    let commands = [
        "CREATE SCHEMA notification ( user_id I64 );",
        "CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );",
        "CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
         notification;",
        "CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;",
        "CREATE RELAY forwarded_notifications SCHEMA notification UNPARAMETRIZED;",
        "CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };",
        "CREATE KAFKA TOPIC INGESTOR notifications_ingestor FROM kafka_main TOPIC 'notifications' \
         OFFSET BY CONSUMER GROUP 'notifications_group' START AT EARLIEST MODE NO ACK ON QUIESCE \
         SUSPEND DECODE USING notification_codec TIMESTAMP NOW TO notifications INHERIT ALL \
         UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        "CREATE DEDUPLICATOR passthrough FROM notifications DETACHED DEDUPLICATE ON SCHEMA \
         notification INHERIT ALL MAX TIME 10m UNPARAMETRIZED TO forwarded_notifications INHERIT \
         ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        "CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications DETACHED TO kafka_main TOPIC \
         'notifications_out' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING \
         notification_codec INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
    ];

    for command in commands {
        nervix_primitives::task::consume_budget().await;
        let result = service
            .test_command(test_command_request(command, "default"), &mut subscriptions)
            .await;
        assert!(
            result.succeeded(),
            "command must succeed: {command}: {}",
            result.message
        );
    }

    let deduplicator = registry
        .get::<CreateDeduplicator>(
            &DomainName::parse("default").expect("valid domain"),
            ModelName::parse("passthrough").expect("valid model name"),
        )
        .expect("registry get should succeed")
        .expect("deduplicator should exist");
    let emitter = registry
        .get::<CreateEmitter>(
            &DomainName::parse("default").expect("valid domain"),
            ModelName::parse("kafka_forward").expect("valid model name"),
        )
        .expect("registry get should succeed")
        .expect("emitter should exist");

    assert_eq!(deduplicator.mode, AckMode::Detached);
    assert_eq!(emitter.mode, AckMode::Detached);

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_creates_junction_model() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    for command in [
        "CREATE SCHEMA notification ( user_id I64 );",
        "CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );",
        "CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA \
         notification;",
        "CREATE RELAY notifications_a SCHEMA notification UNPARAMETRIZED;",
        "CREATE RELAY notifications_b SCHEMA notification UNPARAMETRIZED;",
        "CREATE RELAY notifications_all SCHEMA notification UNPARAMETRIZED;",
        "CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };",
        "CREATE KAFKA TOPIC INGESTOR ingest_a FROM kafka_main TOPIC 'notifications_a' OFFSET BY \
         CONSUMER GROUP 'notifications_a_group' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND \
         DECODE USING notification_codec TIMESTAMP NOW TO notifications_a INHERIT ALL \
         UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        "CREATE KAFKA TOPIC INGESTOR ingest_b FROM kafka_main TOPIC 'notifications_b' OFFSET BY \
         CONSUMER GROUP 'notifications_b_group' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND \
         DECODE USING notification_codec TIMESTAMP NOW TO notifications_b INHERIT ALL \
         UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
        "CREATE JUNCTION join_streams FROM notifications_a, notifications_b UNPARAMETRIZED TO \
         notifications_all INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
    ] {
        nervix_primitives::task::consume_budget().await;
        let result = service
            .test_command(test_command_request(command, "default"), &mut subscriptions)
            .await;
        assert!(
            result.succeeded(),
            "command must succeed: {command}: {}",
            result.message
        );
    }

    let junction = registry
        .get::<CreateJunction>(
            &DomainName::parse("default").expect("valid domain"),
            ModelName::parse("join_streams").expect("valid model name"),
        )
        .expect("registry get should succeed")
        .expect("junction should exist");
    assert_eq!(junction.from.relays().len(), 2);
    assert_eq!(
        junction
            .output_routes
            .relays()
            .next()
            .expect("junction should declare an output")
            .as_str(),
        "notifications_all"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn process_command_creates_deduplicator_model() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    for command in [
        "CREATE SCHEMA transaction ( transaction_id STRING, amount I64 );",
        "CREATE SCHEMA transaction_key (transaction_id STRING);",
        "CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT ( transaction_id string, amount \
         integer );",
        "CREATE WIRE JSON CODEC transaction_codec FROM WIRE SCHEMA transaction_wire TO SCHEMA \
         transaction;",
        "CREATE RELAY inbound SCHEMA transaction UNPARAMETRIZED;",
        "CREATE RELAY deduped SCHEMA transaction UNPARAMETRIZED;",
        "CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };",
        "CREATE KAFKA TOPIC INGESTOR inbound_ingestor FROM kafka_main TOPIC 'inbound' OFFSET BY \
         CONSUMER GROUP 'inbound_group' START AT EARLIEST MODE NO ACK ON QUIESCE SUSPEND DECODE \
         USING transaction_codec TIMESTAMP NOW TO inbound INHERIT ALL UNPARAMETRIZED FLUSH EACH \
         100ms MAX BATCH SIZE 1MiB;",
        "CREATE DEDUPLICATOR dedup_txns FROM inbound DEDUPLICATE ON SCHEMA transaction_key \
         INHERIT transaction_id MAX TIME 10m UNPARAMETRIZED TO deduped INHERIT ALL FLUSH EACH \
         100ms MAX BATCH SIZE 1MiB;",
    ] {
        nervix_primitives::task::consume_budget().await;
        let result = service
            .test_command(test_command_request(command, "default"), &mut subscriptions)
            .await;
        assert!(
            result.succeeded(),
            "command must succeed: {command}: {}",
            result.message
        );
    }

    let deduplicator = registry
        .get::<CreateDeduplicator>(
            &DomainName::parse("default").expect("valid domain"),
            ModelName::parse("dedup_txns").expect("valid model name"),
        )
        .expect("registry get should succeed")
        .expect("deduplicator should exist");
    assert_eq!(
        deduplicator
            .from
            .first()
            .expect("deduplicator should declare an input")
            .as_str(),
        "inbound"
    );
    assert_eq!(
        deduplicator
            .output_routes
            .relays()
            .next()
            .expect("deduplicator should declare an output")
            .as_str(),
        "deduped"
    );
    assert_eq!(
        deduplicator.deduplicate_on.schema.as_str(),
        "transaction_key"
    );
    assert_eq!(
        deduplicator.deduplicate_on.inherit,
        Some(nervix_models::Inheritance::Fields(vec![
            nervix_models::InheritedField {
                field: nervix_models::FieldName::parse("transaction_id").expect("valid name"),
                leak_sensitive: false,
            }
        ]))
    );
    assert_eq!(deduplicator.max_time, "10m");
    assert_eq!(deduplicator.mode, nervix_models::AckMode::Attached);

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn parse_server_statement_accepts_junction_from_application_crate() {
    let parsed = nervix_plexus::server_statement::parse_server_statement(
        "CREATE JUNCTION join_streams FROM ss1, ss2 UNPARAMETRIZED TO ss10 INHERIT ALL FLUSH EACH \
         100ms MAX BATCH SIZE 1MiB;",
    )
    .expect("junction statement should parse");
    let Statement::Create(model) = parsed else {
        panic!("expected create statement");
    };
    assert!(matches!(model.body.as_ref(), Model::Junction(_)));
}

#[test]
fn parse_server_statement_accepts_deduplicator_from_application_crate() {
    let parsed = nervix_plexus::server_statement::parse_server_statement(
        "CREATE DEDUPLICATOR dedup_txns FROM ss1 DEDUPLICATE ON SCHEMA transaction INHERIT ALL \
         MAX TIME 10m UNPARAMETRIZED TO ss2 INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;",
    )
    .expect("deduplicator statement should parse");
    let Statement::Create(model) = parsed else {
        panic!("expected create statement");
    };
    assert!(matches!(model.body.as_ref(), Model::Deduplicator(_)));
}
