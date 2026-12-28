//! Unit tests for the session service command, completion, and choice pipelines.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Session service completion, choice, and command unit tests and child test modules.
//! - **Depends on.** The parent `session_service` module and application test fixtures.
//! - **Must not know.** Transport framing or external harness internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

#[cfg(feature = "testing")]
mod abandoned_installation;
mod application_deadline;
mod completion_context;
mod page_continuation;
mod reference_completion;

use std::time::Duration;

use nervix_client_wire::ChoiceSelection;
use nervix_models::{
    ClientName, ConnectorKind, EndpointName, EndpointType, HttpIngestorEntity, IngestorEntityKind,
    ModelKind, NodeRef, SyslogIngestorEntity,
};

use super::{
    super::{
        subscription::SessionSubscriptions,
        test_fixtures::{
            TestService, build_test_service, build_test_service_inner, named, queue_in_transaction,
            suggestion_values, test_execution_reference,
        },
        transaction::TransactionAttachment,
    },
    *,
};

#[test]
fn completion_pages_cover_candidates_and_reject_a_changed_basis() {
    let request = SuggestRequest::new("SHOW ".to_string(), 5, None)
        .assured("the test cursor is at a character boundary")
        .with_page(2, None)
        .assured("two suggestions fit the bounded page size");
    let basis = CompletionPageBasis::new(&request, 42);
    let candidates = ["ALPHA", "BETA", "GAMMA"]
        .into_iter()
        .map(|value| Suggestion {
            value: value.to_string(),
            kind: SuggestionKind::Text,
            edit: TextEdit {
                start: 5,
                end: 5,
                replacement: value.to_string(),
            },
        })
        .collect::<Vec<_>>();
    let first = basis.page(&request, candidates.clone());
    assert_eq!(first.status, SuggestionStatus::Ready);
    assert_eq!(first.suggestions.len(), 2);
    let next = first.continuation.assured("a third candidate remains");
    let next_request = request
        .with_page(2, Some(next))
        .assured("the second page uses the same bounded size");
    let second = basis.page(&next_request, candidates.clone());
    assert_eq!(second.suggestions.len(), 1);
    assert_eq!(second.suggestions[0].value, "GAMMA");
    assert!(second.continuation.is_none());

    let mut changed_candidates = candidates.clone();
    changed_candidates[2].value = "DELTA".to_string();
    assert_eq!(
        basis.page(&next_request, changed_candidates).status,
        SuggestionStatus::StaleContext
    );

    let changed = CompletionPageBasis::new(&next_request, 43);
    assert_eq!(
        changed.page(&next_request, candidates).status,
        SuggestionStatus::StaleContext
    );
}

#[test]
fn choice_pages_bind_typed_dependencies_search_candidates_and_revision() {
    let request = |search: &str, cursor| {
        ChoiceLookupRequest::new(
            ChoiceTarget::PlacementPolicy,
            Vec::new(),
            search.to_string(),
        )
        .with_page(3, cursor)
        .assured("three choices fit the bounded page size")
    };
    let first_request = request("", None);
    let basis = ChoicePageBasis::new(&first_request, 42);
    let candidates =
        choices_for(&first_request).assured("placement policy choices need no dependencies");
    let first = basis.page(&first_request, candidates.clone());
    assert_eq!(first.status, ChoiceStatus::Ready);
    assert_eq!(first.choices.len(), 3);
    let cursor = first.page_cursor.assured("the fourth choice remains");

    let next_request = request("", Some(cursor.clone()));
    let second = basis.page(&next_request, candidates);
    assert_eq!(second.status, ChoiceStatus::Ready);
    assert_eq!(
        second.choices[0].value,
        ChoiceValue::PlacementPolicy(PlacementPolicy::SuggestSeparation)
    );
    assert!(second.page_cursor.is_none());

    let schema_content_request = ChoiceLookupRequest::new(
        ChoiceTarget::Schema,
        vec![ChoiceSelection {
            value: ChoiceValue::Domain(DomainName::parse("tenant").assured("valid domain")),
        }],
        String::new(),
    )
    .with_page(1, None)
    .assured("one choice fits the bounded page size");
    let schema_candidates = vec![
        Choice {
            value: ChoiceValue::Model(NodeRef::new(
                ModelKind::Schema,
                ModelName::parse("first").assured("valid schema name"),
            )),
            presentation: ChoicePresentation {
                label: "first".to_string(),
                detail: Some("1 fields".to_string()),
                group: Some("Schema".to_string()),
            },
        },
        Choice {
            value: ChoiceValue::Model(NodeRef::new(
                ModelKind::Schema,
                ModelName::parse("second").assured("valid schema name"),
            )),
            presentation: ChoicePresentation {
                label: "second".to_string(),
                detail: Some("1 fields".to_string()),
                group: Some("Schema".to_string()),
            },
        },
    ];
    let first = ChoicePageBasis::new(&schema_content_request, 42)
        .with_content_digest("first schema shape".to_string())
        .page(&schema_content_request, schema_candidates.clone());
    let continued = ChoiceLookupRequest::new(
        ChoiceTarget::Schema,
        schema_content_request.dependencies().to_vec(),
        String::new(),
    )
    .with_page(1, first.page_cursor)
    .assured("one choice fits the bounded page size");
    assert_eq!(
        ChoicePageBasis::new(&continued, 42)
            .with_content_digest("changed schema shape".to_string())
            .page(&continued, schema_candidates)
            .status,
        ChoiceStatus::StaleContext
    );

    assert_eq!(
        ChoicePageBasis::new(&next_request, 43)
            .page(
                &next_request,
                choices_for(&next_request)
                    .assured("the continued policy lookup has no dependencies"),
            )
            .status,
        ChoiceStatus::StaleContext
    );

    let searched = request("separating", None);
    let searched = choices_for(&searched).assured("the searched policy lookup has no dependencies");
    assert_eq!(searched.len(), 1);
    assert_eq!(searched[0].presentation.label, "SUGGEST SEPARATION");
}

#[test]
fn choice_lookup_reports_missing_typed_dependencies() {
    let pace = ChoiceLookupRequest::new(
        ChoiceTarget::DomainPace,
        vec![ChoiceSelection {
            value: ChoiceValue::PlacementPolicy(PlacementPolicy::Neutral),
        }],
        String::new(),
    );
    assert_eq!(choices_for(&pace), Err(ChoiceStatus::MissingContext));
}

#[test]
fn window_output_diagnostic_keeps_cause_and_model_span() {
    use nervix_models::{ConversionFunction, RelayName};
    use nervix_vm::{FrontendError, FrontendErrorKind, window::WindowAggregateError};

    let query = "CREATE WINDOW PROCESSOR hourly_total";
    let domain = DomainName::parse("default").assured("default is a valid domain name");
    let identifier = named::<ModelName>("hourly_total");
    let error = error_stack::Report::new(FrontendError {
        span: (0..0).into(),
        kind: FrontendErrorKind::MissingConversionTarget {
            function: ConversionFunction::Parse,
        },
    })
    .change_context(WindowAggregateError::LowerExpression)
    .change_context(RegistryError::WindowRouteLower {
        domain: domain.clone(),
        processor: identifier.clone(),
        route: RelayName::parse("summaries").assured("summaries is a valid relay name"),
    });
    let response = create_registry_error_response(query, &domain, &identifier, &error);

    assert!(!response.succeeded());
    assert!(response.message.starts_with(
        "model 'hourly_total' in domain 'default' is invalid: window output 'summaries' is \
         invalid:"
    ));
    assert!(response.message.contains("Write PARSE::<I64>(...)"));
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(24..36));
    assert_eq!(response.diagnostics[0].message, response.message);
}

#[test]
fn diagnostic_and_registry_error_helpers_map_spans() {
    let parse_diagnostic = ParseDiagnostic {
        message: "unexpected token".to_string(),
        span: 3..7,
    };
    let mapped = map_diagnostic(&parse_diagnostic);
    assert_eq!(mapped.message, "unexpected token");
    assert_eq!(mapped.span, Some(3..7));

    let response = error_response("parse error", std::slice::from_ref(&parse_diagnostic));
    assert!(!response.succeeded());
    assert_eq!(response.message, "parse error");
    assert_eq!(response.diagnostics, vec![mapped]);

    let query = "CREATE RELAY orders SCHEMA notification UNPARAMETRIZED;";
    let identifier = named("orders");
    assert_eq!(find_identifier_span(query, &identifier), Some(13..19));

    let domain = DomainName::parse("default").expect("valid domain");
    let err = error_stack::Report::new(RegistryError::AlreadyExists {
        domain: "default".to_string(),
        identifier: "orders".to_string(),
    });
    let registry_response = create_registry_error_response(query, &domain, &identifier, &err);
    assert!(!registry_response.succeeded());
    assert!(registry_response.message.contains("orders"));
    assert_eq!(registry_response.diagnostics.len(), 1);
    assert_eq!(registry_response.diagnostics[0].span, Some(13..19));
    assert_eq!(
        infer_kind_from_error_target(&err, &identifier),
        Some("model")
    );

    let missing_target = error_stack::Report::new(RegistryError::NotFound {
        domain: "default".to_string(),
        identifier: "other".to_string(),
    });
    assert_eq!(
        infer_kind_from_error_target(&missing_target, &identifier),
        None
    );
}

#[test]
fn a_client_a_binding_refuses_names_its_key_and_underlines_the_client() {
    let domain = DomainName::parse("default").expect("valid domain");
    let ingestor: ModelName = named("logs");
    let query = "CREATE SYSLOG LISTENER INGESTOR logs FROM forwarder MODE NO ACK ON QUIESCE \
                 SUSPEND DECODE USING lines TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;";
    let err = error_stack::Report::new(nervix_models::ClientConfigSchemaError::MissingEntityKey {
        key: "max_connections",
        block: nervix_models::ClientConfigBlock::Ingestor,
        entity: nervix_models::ClientConfigEntity::Ingestor(IngestorEntityKind::Syslog(
            SyslogIngestorEntity::Listener,
        )),
    })
    .change_context(RegistryError::IngestorClientConfig {
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        kind: IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener),
        client: ClientName::parse("forwarder").expect("valid client name"),
    });
    let response = create_registry_error_response(query, &domain, &ingestor, &err);
    assert!(!response.succeeded());
    assert_eq!(
        response.message,
        "SYSLOG LISTENER ingestor 'logs' in domain 'default' cannot use client 'forwarder': \
         missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER \
         ingestor"
    );
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(42..51));
}

#[test]
fn a_source_reference_of_the_wrong_kind_is_underlined() {
    let domain = DomainName::parse("default").expect("valid domain");
    let ingestor: ModelName = named("logs");

    let query = "CREATE SYSLOG LISTENER INGESTOR logs FROM cache MODE NO ACK ON QUIESCE SUSPEND \
                 DECODE USING lines TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;";
    let err = error_stack::Report::new(RegistryError::IngestorClientConnectorMismatch {
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        kind: IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener),
        client: ClientName::parse("cache").expect("valid client name"),
        required: ConnectorKind::Syslog,
        found: ConnectorKind::Redis,
    });
    let response = create_registry_error_response(query, &domain, &ingestor, &err);
    assert!(!response.succeeded());
    assert_eq!(
        response.message,
        "SYSLOG LISTENER ingestor 'logs' in domain 'default' requires a SYSLOG client, but client \
         'cache' is a REDIS client"
    );
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(42..47));

    let query = "CREATE HTTP ENDPOINT INGESTOR logs FROM socket MODE NO ACK ON QUIESCE BUFFER MAX \
                 SIZE 1MiB RESPOND IMMEDIATE DECODE USING lines TO events INHERIT ALL \
                 UNPARAMETRIZED FLUSH IMMEDIATE;";
    let err = error_stack::Report::new(RegistryError::IngestorEndpointTypeMismatch {
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        kind: IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
        endpoint: EndpointName::parse("socket").expect("valid endpoint name"),
        required: EndpointType::Http,
        found: EndpointType::Websockets,
    });
    let response = create_registry_error_response(query, &domain, &ingestor, &err);
    assert!(!response.succeeded());
    assert_eq!(
        response.message,
        "HTTP ENDPOINT ingestor 'logs' in domain 'default' requires a HTTP ENDPOINT, but endpoint \
         'socket' is WEBSOCKETS ENDPOINT"
    );
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(40..46));
}

#[test]
fn a_rejected_source_names_its_stage_and_keeps_every_span() {
    let query = "USE demo;\nCREATE SCHEMA broken (id BOGUS);";
    let parse = nervix_plexus::client_statement::parse_client_statement_sources(query)
        .expect_err("BOGUS is not a type");
    let response = rejected_source_response(parse.current_context());
    assert!(!response.succeeded());
    assert_eq!(response.message, "parse error");
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(35..40));

    let query = "USE demo;\nCREATE SCHEMA broken (id STRING @);";
    let lex = nervix_plexus::client_statement::parse_client_statement_sources(query)
        .expect_err("`@` starts no token");
    let response = rejected_source_response(lex.current_context());
    assert!(!response.succeeded());
    assert_eq!(response.message, "lex error");
    assert_eq!(response.diagnostics.len(), 1);
    assert_eq!(response.diagnostics[0].span, Some(42..43));
}

#[nervix_primitives::test]
async fn placement_member_completion_expands_all_schedulable_runtime_names() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    let configured = service
        .test_command(
            CommandRequest {
                query: "BEGIN; CREATE SCHEMA placement_event ( id I64 ); CREATE RELAY plain_input \
                        SCHEMA placement_event UNPARAMETRIZED; CREATE RELAY eligible_state SCHEMA \
                        placement_event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP; \
                        CREATE RELAY plain_output SCHEMA placement_event UNPARAMETRIZED; CREATE \
                        JUNCTION eligible_processor FROM plain_input UNPARAMETRIZED TO \
                        plain_output INHERIT ALL FLUSH IMMEDIATE; COMMIT;"
                    .to_string(),
                domain: Some(named("default")),
                execution_reference: test_execution_reference(),
                expected_transaction_position: None,
                expected_preview: None,
            },
            &mut subscriptions,
        )
        .await;
    assert!(
        configured.succeeded(),
        "placement completion fixture should configure: {configured:?}"
    );

    let input = "CREATE PLACEMENT policy FROM ";
    let request = SuggestRequest::new(input.to_string(), input.len(), Some(named("default")))
        .assured("the end of the input is a character boundary");
    let response = service
        .process_suggest(request, &subscriptions.view())
        .await;
    let values = response
        .suggestions
        .into_iter()
        .map(|suggestion| suggestion.value)
        .collect::<Vec<_>>();

    assert!(
        values.contains(&"eligible_processor".to_string()),
        "{values:?}"
    );
    assert!(values.contains(&"eligible_state".to_string()), "{values:?}");
    assert!(values.contains(&"plain_input".to_string()), "{values:?}");
    assert!(values.contains(&"plain_output".to_string()), "{values:?}");
    assert!(
        !values.contains(&"ref:runtime_node".to_string()),
        "{values:?}"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn completion_offers_models_queued_in_the_open_transaction() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE SCHEMA queued_order ( order_id I64 );",
    )
    .await;

    let values = suggestion_values(&service, &subscriptions, "CREATE RELAY orders SCHEMA ").await;
    assert!(values.contains(&"queued_order".to_string()), "{values:?}");

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn schema_field_completion_uses_ordered_queued_alterations() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE SCHEMA queued_order ( first I64, secret STRING );",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "ALTER SCHEMA queued_order DROP FIELD first, ADD FIELD current I64;",
    )
    .await;

    let values = suggestion_values(
        &service,
        &subscriptions,
        "ALTER SCHEMA queued_order DROP FIELD ",
    )
    .await;
    assert_eq!(values, vec!["current", "secret"]);

    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE WIRE JSON SCHEMA queued_wire MODE STRICT ( value integer, secret string );",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "ALTER WIRE JSON SCHEMA queued_wire RENAME FIELD value TO current;",
    )
    .await;
    let wire_values = suggestion_values(
        &service,
        &subscriptions,
        "ALTER WIRE JSON SCHEMA queued_wire DROP FIELD ",
    )
    .await;
    assert_eq!(wire_values, vec!["current", "secret"]);

    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE WIRE CBOR SCHEMA queued_cbor MODE STRICT ( value integer );",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE WIRE AVRO SCHEMA queued_avro MODE STRICT ( value long );",
    )
    .await;
    let cbor_values = suggestion_values(
        &service,
        &subscriptions,
        "ALTER WIRE CBOR SCHEMA queued_cbor DROP FIELD ",
    )
    .await;
    assert_eq!(cbor_values, vec!["value"]);
    let avro_values = suggestion_values(
        &service,
        &subscriptions,
        "ALTER WIRE AVRO SCHEMA queued_avro DROP FIELD ",
    )
    .await;
    assert_eq!(avro_values, vec!["value"]);

    subscriptions.stop_all().await;
    std::fs::remove_dir_all(&path)
        .discarded("the temporary test fixture is already isolated from the next test");
}

#[nervix_primitives::test]
async fn route_expression_completion_resolves_queued_relay_fields_and_vm_builtins() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE SCHEMA event ( value I64, other STRING );",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;",
    )
    .await;

    let prefix = "CREATE JUNCTION normalizer FROM incoming UNPARAMETRIZED TO outgoing SET value = ";
    let functions = suggestion_values(&service, &subscriptions, &format!("{prefix}co")).await;
    assert!(functions.contains(&"coalesce".to_string()), "{functions:?}");
    assert!(!functions.contains(&"write_header".to_string()));

    let fields = suggestion_values(&service, &subscriptions, &format!("{prefix}input.va")).await;
    assert_eq!(fields, vec!["value"]);

    let endpoint = suggestion_values(
        &service,
        &subscriptions,
        "CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE \
         1MiB RESPOND IMMEDIATE DECODE USING codec TO outgoing SET value = read_",
    )
    .await;
    assert_eq!(endpoint, vec!["read_header", "read_headers"]);
    let mqtt = suggestion_values(
        &service,
        &subscriptions,
        "CREATE MQTT TOPIC INGESTOR source FROM broker TOPIC 'events' SESSION PERSISTENT QOS 1 \
         MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec TO outgoing SET value = read_",
    )
    .await;
    assert_eq!(mqtt, vec!["read_header", "read_headers"]);
    let redis = suggestion_values(
        &service,
        &subscriptions,
        "CREATE REDIS PUBSUB INGESTOR source FROM broker CHANNEL 'events' MODE NO ACK ON QUIESCE \
         DROP DECODE USING codec TO outgoing SET value = read_",
    )
    .await;
    assert!(redis.is_empty(), "{redis:?}");

    let kafka = suggestion_values(
        &service,
        &subscriptions,
        "CREATE KAFKA TOPIC EMITTER emitter FROM incoming TO broker TOPIC 'events' MODE NO ACK \
         RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE write_",
    )
    .await;
    assert_eq!(kafka, vec!["write_header"]);
    let sentry = suggestion_values(
        &service,
        &subscriptions,
        "CREATE SENTRY EVENT EMITTER emitter FROM incoming TO client MODE ACK RETRY POLICY \
         BACKOFF 250ms MAX 30s ENCODE USING codec INVOKE write_",
    )
    .await;
    assert!(sentry.is_empty(), "{sentry:?}");

    subscriptions.stop_all().await;
    std::fs::remove_dir_all(&path)
        .discarded("the temporary test fixture is already isolated from the next test");
}

#[nervix_primitives::test]
async fn completion_reports_stale_context_when_an_attached_transaction_loses_its_domain() {
    let TestService { service, path, .. } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();
    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;

    let input = "DROP SCHEMA ";
    for domain in [None, Some(named("another_domain"))] {
        let request = SuggestRequest::new(input.to_string(), input.len(), domain)
            .assured("the test cursor is at the end of the input");
        let outcome = service
            .process_suggest(request, &subscriptions.view())
            .await;
        assert_eq!(outcome.status, SuggestionStatus::StaleContext);
        assert!(outcome.suggestions.is_empty());
    }

    subscriptions.stop_all().await;
    std::fs::remove_dir_all(&path)
        .discarded("the temporary test fixture is already isolated from the next test");
}

#[nervix_primitives::test]
async fn completion_hides_models_dropped_in_the_open_transaction() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(
        &service,
        &mut subscriptions,
        "BEGIN; CREATE SCHEMA committed_order ( order_id I64 ); CREATE RELAY committed_orders \
         SCHEMA committed_order UNPARAMETRIZED; COMMIT;",
    )
    .await;

    let committed = suggestion_values(&service, &subscriptions, "DROP RELAY ").await;
    assert!(
        committed.contains(&"committed_orders".to_string()),
        "{committed:?}"
    );

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(&service, &mut subscriptions, "DROP RELAY committed_orders;").await;

    let dropped = suggestion_values(&service, &subscriptions, "DROP RELAY ").await;
    assert!(
        !dropped.contains(&"committed_orders".to_string()),
        "{dropped:?}"
    );

    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE RELAY committed_orders SCHEMA committed_order UNPARAMETRIZED;",
    )
    .await;

    let recreated = suggestion_values(&service, &subscriptions, "DROP RELAY ").await;
    assert!(
        recreated.contains(&"committed_orders".to_string()),
        "{recreated:?}"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn completion_keeps_queued_models_out_of_other_sessions() {
    let (
        TestService {
            service,
            registry,
            path,
        },
        consensus,
    ) = {
        #[cfg(feature = "testing")]
        {
            build_test_service_inner(true, None, Runtime::new()).await
        }
        #[cfg(not(feature = "testing"))]
        {
            build_test_service_inner(true, Runtime::new()).await
        }
    };
    let mut writer = SessionSubscriptions::new();
    let mut observer = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut writer, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut writer,
        "CREATE SCHEMA isolated_order ( order_id I64 );",
    )
    .await;

    let bound = suggestion_values(&service, &writer, "CREATE RELAY orders SCHEMA ").await;
    assert!(bound.contains(&"isolated_order".to_string()), "{bound:?}");

    let unbound = suggestion_values(&service, &observer, "CREATE RELAY orders SCHEMA ").await;
    assert!(
        !unbound.contains(&"isolated_order".to_string()),
        "{unbound:?}"
    );

    writer.stop_all().await;
    observer.stop_all().await;
    nervix_primitives::time::timeout(Duration::from_secs(30), async {
        let runtime = &service.inner.runtime;
        runtime.shutdown().await;
        consensus.shutdown().await;
    })
    .await
    .expect("the completion fixture joins its runtime and consensus storage before teardown");
    drop(writer);
    drop(observer);
    drop(service);
    drop(registry);
    drop(consensus);
    std::fs::remove_dir_all(&path).expect("the stopped completion fixture directory is removed");
}

#[nervix_primitives::test]
async fn completion_drops_queued_models_until_a_detached_transaction_is_attached() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE SCHEMA detached_order ( order_id I64 );",
    )
    .await;
    let transaction_id = subscriptions
        .transaction_id()
        .expect("BEGIN must bind a transaction")
        .to_string();

    let bound = suggestion_values(&service, &subscriptions, "CREATE RELAY orders SCHEMA ").await;
    assert!(bound.contains(&"detached_order".to_string()), "{bound:?}");

    // A leadership change leaves the replicated transaction intact while the leader-local
    // binding is gone, which is what the session observes until it attaches again.
    service.inner.transaction_bindings.remove(&transaction_id);

    let detached = suggestion_values(&service, &subscriptions, "CREATE RELAY orders SCHEMA ").await;
    assert!(
        !detached.contains(&"detached_order".to_string()),
        "{detached:?}"
    );

    let attached = service
        .attach_transaction(transaction_id.clone(), &mut subscriptions)
        .await;
    assert!(
        matches!(attached, TransactionAttachment::Attached { .. }),
        "reattach must succeed: {attached:?}"
    );

    let reattached =
        suggestion_values(&service, &subscriptions, "CREATE RELAY orders SCHEMA ").await;
    assert!(
        reattached.contains(&"detached_order".to_string()),
        "{reattached:?}"
    );

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn completion_moves_queued_models_to_the_session_that_takes_the_transaction_over() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut first = SessionSubscriptions::new();
    let mut second = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut first, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut first,
        "CREATE SCHEMA takeover_order ( order_id I64 );",
    )
    .await;
    let transaction_id = first
        .transaction_id()
        .expect("BEGIN must bind a transaction")
        .to_string();

    let attached = service
        .attach_transaction(transaction_id.clone(), &mut second)
        .await;
    assert!(
        matches!(attached, TransactionAttachment::Attached { .. }),
        "takeover must succeed: {attached:?}"
    );

    let displaced = suggestion_values(&service, &first, "CREATE RELAY orders SCHEMA ").await;
    assert!(
        !displaced.contains(&"takeover_order".to_string()),
        "{displaced:?}"
    );

    let holder = suggestion_values(&service, &second, "CREATE RELAY orders SCHEMA ").await;
    assert!(holder.contains(&"takeover_order".to_string()), "{holder:?}");

    first.stop_all().await;
    second.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}

#[nervix_primitives::test]
async fn placement_member_completion_expands_queued_runtime_names() {
    let TestService {
        service,
        registry: _registry,
        path,
    } = build_test_service(true).await;
    let mut subscriptions = SessionSubscriptions::new();

    queue_in_transaction(&service, &mut subscriptions, "BEGIN;").await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE SCHEMA queued_event ( id I64 );",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE RELAY queued_state SCHEMA queued_event UNPARAMETRIZED WITH MATERIALIZED STATE \
         LAST BY TIMESTAMP;",
    )
    .await;
    queue_in_transaction(
        &service,
        &mut subscriptions,
        "CREATE RELAY queued_plain SCHEMA queued_event UNPARAMETRIZED;",
    )
    .await;

    let values = suggestion_values(&service, &subscriptions, "CREATE PLACEMENT policy FROM ").await;
    assert!(values.contains(&"queued_state".to_string()), "{values:?}");
    assert!(values.contains(&"queued_plain".to_string()), "{values:?}");

    subscriptions.stop_all().await;
    let _ = std::fs::remove_dir_all(&path);
}
