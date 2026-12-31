//! Integration of the Elasticsearch emitters with the pinned, secured fixture.
//!
//! Layer: test harness.
//! - **Owns.** Independent verification of the writer's request scope and per-item outcomes.
//! - **Depends on.** The production connector boundary and controlled HTTPS fixture.
//! - **Must not know.** The runtime's retry decisions or the connector's bulk parser.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks provisioned Elasticsearch writes")
)]

use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ClientPlaces, ClientResourceMounts, EmitterConnector, EmitterFinish, EmitterHost,
    EmitterLifecycle, EmitterRecordPosition, EntityVerificationError, MappedEmitterCarrier,
    MappedEmitterRows, PerRecordOutcomeParts, PooledClientLease, ResolvedClientConfig, RowEmitter,
    physical_time::actual_utc_now,
};
use nervix_connector_elasticsearch::{
    ElasticsearchDataStreamEmitter, ElasticsearchDataStreamEmitterConfig,
    ElasticsearchIndexEmitter, ElasticsearchIndexEmitterConfig, validate_client_configuration,
};
use nervix_connector_fake::{FakeEmitterHost, FakePooledClientWaits};
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings};
use nervix_execution::{ExecutionConfig, Executor};
use nervix_models::{
    ClientConfigEntry, ConnectorEvent, ElasticsearchDataStreamName, ElasticsearchIndexName,
    EmitterBatchPolicy, EmitterEntityCapabilities,
};
use nervix_primitives::{
    sync::{Arc, StdArc, oneshot},
    time::{Instant, timeout},
};
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment,
    elasticsearch::{
        ApiKey, Fixture,
        peer::{DelayStage, FaultProxy, ProxyAction, ReplyTime},
    },
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

#[nervix_primitives::test]
async fn secured_writer_settles_only_proven_bulk_creates() {
    let mut environment = DependencyEnvironment::new(
        format!("elasticsearch-writer-{}", uuid::Uuid::now_v7()),
        ContainerMode::from_environment(),
    );
    environment
        .start_elasticsearch()
        .await
        .assured("the secured service starts");
    let proxy = environment
        .start_elasticsearch_fault_proxy(Vec::new())
        .await
        .assured("the controlled HTTPS peer starts");
    exercise_writer(
        environment
            .elasticsearch()
            .assured("Elasticsearch is ready"),
        &proxy,
    )
    .await;
    proxy
        .close()
        .await
        .assured("each controlled response was consumed");
    environment
        .shutdown()
        .await
        .assured("the test removes its Elasticsearch resources");
}

#[nervix_primitives::test]
async fn secured_stream_writer_follows_rollover_and_repairs_missing_target() {
    let mut environment = DependencyEnvironment::new(
        format!("elasticsearch-stream-writer-{}", uuid::Uuid::now_v7()),
        ContainerMode::from_environment(),
    );
    environment
        .start_elasticsearch()
        .await
        .assured("the secured service starts");
    let proxy = environment
        .start_elasticsearch_fault_proxy(Vec::new())
        .await
        .assured("the controlled HTTPS peer starts");
    let fixture = environment
        .elasticsearch()
        .assured("Elasticsearch is ready");
    let scope = fixture.open_scope();
    let operator = scope.scope();
    let target = operator.data_stream_name("events");
    let template = operator.template_name("events");
    let writer = operator
        .create_writer_api_key(&[&target])
        .await
        .assured("the writer can only view metadata and create documents in the stream");
    let reader = operator
        .create_reader_api_key(&[&target])
        .await
        .assured("an independent key can read the stream");
    let reader = fixture
        .client_with_api_key(&reader)
        .assured("the reader verifies TLS");
    let (host, places) = writer_host().await;
    let first = stream_rows(&["same", "invalid", "absent"], &[Some(1), Some(-1), None]);
    let mut emitter = ElasticsearchDataStreamEmitter::open(
        stream_configuration(&proxy, &writer, &target, &first),
        EmitterHost::leasing_client_places(host.clone(), places.clone()),
    )
    .await
    .assured("opening a stream writer requires no network effect");
    let missing = emitter
        .verify_entity()
        .assured("a new writer first verifies its stream")
        .await;
    assert!(
        matches!(missing, Err(error) if matches!(error.current_context(), EntityVerificationError::Missing(_)))
    );
    operator
        .create_data_stream(&target, &template, json!({}))
        .await
        .assured("the operator repairs the missing stream");
    emitter
        .verify_entity()
        .assured("the writer retries verification")
        .await
        .assured("a key scoped to the logical stream can verify its write index");

    let initial = publish(&mut emitter, &first).await;
    assert_eq!(initial.delivered.len(), 1);
    assert_eq!(initial.delivered[0].row_index, 0);
    assert_eq!(
        initial
            .rejected
            .iter()
            .map(|row| row.id.row_index)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(initial.lost_in_flight.is_empty() && initial.infrastructure_error.is_none());

    let (received, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    proxy
        .script_next_bulk(ProxyAction::Delay {
            stage: DelayStage::BeforeForward,
            timing: ReplyTime::OnRelease(released),
            received: Some(received),
        })
        .await;
    let second = stream_rows(&["same"], &[Some(2)]);
    let (rolled, after_rollover) = futures_util::future::join(
        async {
            timeout(Duration::from_secs(10), waiting)
                .await
                .assured("the writer started the bulk request")
                .assured("the proxy held the write");
            let rolled = operator
                .rollover_data_stream(&target)
                .await
                .assured("the operator rolls over the stream before the write arrives");
            release
                .send(())
                .assured("rollover finished while the request was waiting");
            rolled
        },
        publish(&mut emitter, &second),
    )
    .await;
    assert_eq!(rolled["rolled_over"], true);
    assert_eq!(after_rollover.delivered.len(), 1);
    assert!(after_rollover.rejected.is_empty() && after_rollover.lost_in_flight.is_empty());
    assert!(after_rollover.infrastructure_error.is_none());

    operator
        .refresh(&target)
        .await
        .assured("the independent reader can see both documents");
    let search: Value = reader
        .request(Method::GET, &[&target, "_search"])
        .send()
        .await
        .assured("the independent reader reaches the stream")
        .error_for_status()
        .assured("the secured read succeeds")
        .json()
        .await
        .assured("readback supplies the exact sources");
    let documents = search["hits"]["hits"]
        .as_array()
        .assured("the reader gets individual documents");
    assert_eq!(documents.len(), 2);
    for (index, timestamp) in [
        (&rolled["old_index"], "1970-01-01T00:00:00.000000001Z"),
        (&rolled["new_index"], "1970-01-01T00:00:00.000000002Z"),
    ] {
        assert!(documents.iter().any(|document| document["_id"] == "same"
            && &document["_index"] == index
            && document["_source"]["@timestamp"] == timestamp));
    }
    let other_stream = operator.data_stream_name("unrelated");
    let wrong_grant = operator
        .create_writer_api_key(&[&other_stream])
        .await
        .assured("the operator issues a valid key scoped to a different stream");
    let mut wrong_writer = ElasticsearchDataStreamEmitter::open(
        stream_configuration(&proxy, &wrong_grant, &target, &first),
        EmitterHost::leasing_client_places(host.clone(), places.clone()),
    )
    .await
    .assured("offline validation accepts a well-formed key");
    let denied = wrong_writer
        .verify_entity()
        .assured("the destination still needs verification")
        .await;
    assert!(
        matches!(denied, Err(error) if matches!(error.current_context(), EntityVerificationError::Refused { .. }))
    );
    operator
        .create_index(
            &other_stream,
            json!({}),
            json!({"@timestamp": {"type": "date_nanos"}}),
        )
        .await
        .assured("the other name is a concrete index with a compatible mapping");
    let mut wrong_target = ElasticsearchDataStreamEmitter::open(
        stream_configuration(&proxy, &wrong_grant, &other_stream, &first),
        EmitterHost::leasing_client_places(host, places),
    )
    .await
    .assured("the literal name alone says nothing about its destination kind");
    let ordinary = wrong_target
        .verify_entity()
        .assured("the stream must be looked up")
        .await;
    assert!(
        matches!(ordinary, Err(error) if matches!(error.current_context(), EntityVerificationError::Missing(_) | EntityVerificationError::Incompatible { .. }))
    );

    let requests = proxy
        .close()
        .await
        .assured("each controlled request was consumed");
    let writes: Vec<_> = requests
        .iter()
        .filter(|request| request.method != "GET")
        .collect();
    assert_eq!(writes.len(), 2);
    assert!(writes.iter().all(|write| {
        write.method == "POST"
            && write
                .path_and_query
                .starts_with(&format!("/{target}/_bulk?"))
            && write
                .path_and_query
                .split(['?', '&'])
                .any(|part| part == "require_data_stream=true")
    }));
    assert!(
        requests
            .iter()
            .all(|request| request.authorization_scheme.as_deref() == Some("ApiKey"))
    );
    drop(wrong_target);
    drop(wrong_writer);
    drop(emitter);
    scope
        .close()
        .await
        .assured("the operator removes the scoped stream and its credentials");
    environment
        .shutdown()
        .await
        .assured("the test removes its Elasticsearch resources");
}

async fn exercise_writer(fixture: &Fixture, proxy: &FaultProxy) {
    let scope = fixture.open_scope();
    let target = scope.scope().index_name("readings");
    scope
        .scope()
        .create_index(
            &target,
            json!({"number_of_replicas": 1}),
            json!({"reading": {"type": "long"}}),
        )
        .await
        .assured("the operator creates the index");
    let writer = scope
        .scope()
        .create_writer_api_key(&[&target])
        .await
        .assured("the writer is granted create_doc and view_index_metadata only");
    let reader = scope
        .scope()
        .create_reader_api_key(&[&target])
        .await
        .assured("an independent key can read the stored documents");
    let reader = fixture
        .client_with_api_key(&reader)
        .assured("the independent reader verifies TLS");

    let config = writer_configuration(proxy, &writer);
    validate_client_configuration(&config).assured("the configuration is valid offline");

    let (host, places) = writer_host().await;
    let shape = rows(&["sample"], &[0]);
    let mut emitter = ElasticsearchIndexEmitter::open(
        ElasticsearchIndexEmitterConfig {
            client: config.clone(),
            index: ElasticsearchIndexName::parse(&target)
                .assured("the fixture names a concrete index"),
            projection: shape.schema(),
            document_id: true,
            batch: EmitterBatchPolicy {
                max_messages: 4_u32
                    .try_into()
                    .assured("a request may contain up to four documents"),
                max_size: "512KiB".parse().assured("the local body limit is valid"),
            },
        },
        EmitterHost::leasing_client_places(host.clone(), places.clone()),
    )
    .await
    .assured("the connector opens without a network write");
    emitter
        .verify_entity()
        .assured("the new connector verifies metadata before a write")
        .await
        .assured("its scoped view_index_metadata grant resolves the provisioned index");

    let mixed = publish(&mut emitter, &rows(&["one", "one", "two"], &[1, 999, 2])).await;
    assert_eq!(
        mixed
            .delivered
            .iter()
            .map(|id| id.row_index)
            .collect::<Vec<_>>(),
        [0, 2]
    );
    assert_eq!(mixed.rejected.len(), 1);
    assert_eq!(mixed.rejected[0].id.row_index, 1);
    assert!(mixed.lost_in_flight.is_empty() && mixed.infrastructure_error.is_none());
    assert_eq!(
        host.observations().events[&ConnectorEvent::ElasticsearchCreateWithShardShortfall],
        2
    );

    proxy.shorten_next_bulk_reply(1).await;
    let interrupted = publish(&mut emitter, &rows(&["three", "four"], &[3, 4])).await;
    assert_eq!(
        interrupted
            .delivered
            .iter()
            .map(|id| id.row_index)
            .collect::<Vec<_>>(),
        [0]
    );
    assert_eq!(
        interrupted
            .lost_in_flight
            .iter()
            .map(|id| id.row_index)
            .collect::<Vec<_>>(),
        [1]
    );
    assert!(interrupted.infrastructure_error.is_some());
    let replay = publish(&mut emitter, &rows(&["four"], &[555])).await;
    assert!(replay.delivered.is_empty());
    assert_eq!(replay.rejected.len(), 1);

    let refused = publish_through_refusal(&mut emitter, proxy).await;
    assert!(
        refused.delivered.is_empty()
            && refused.lost_in_flight.is_empty()
            && refused.rejected.is_empty()
    );
    assert!(refused.infrastructure_error.is_some());
    let retried = publish(&mut emitter, &rows(&["five"], &[5])).await;
    assert_eq!(retried.delivered.len(), 1);

    proxy
        .script_next_bulk(ProxyAction::ServiceError {
            status: StatusCode::FORBIDDEN,
            body: json!({"message": "a refusal with no Elasticsearch error type"}),
            received: None,
        })
        .await;
    let unauthorized = publish(&mut emitter, &rows(&["unverified"], &[9])).await;
    assert!(unauthorized.delivered.is_empty() && unauthorized.rejected.is_empty());
    assert_eq!(unauthorized.lost_in_flight.len(), 1);
    assert!(unauthorized.infrastructure_error.is_some());

    proxy
        .script_next_bulk(ProxyAction::ServiceError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            body: json!({"status": 413, "error": {"type": "content_too_long_exception"}}),
            received: None,
        })
        .await;
    let divided = publish(&mut emitter, &rows(&["six", "seven"], &[6, 7])).await;
    assert_eq!(divided.delivered.len(), 2);
    assert!(divided.lost_in_flight.is_empty() && divided.infrastructure_error.is_none());
    assert_eq!(host.observations().subdivisions, 1);

    for (id, expected) in [
        ("one", 1),
        ("two", 2),
        ("three", 3),
        ("four", 4),
        ("five", 5),
        ("six", 6),
        ("seven", 7),
    ] {
        let answer: Value = reader
            .request(Method::GET, &[&target, "_doc", id])
            .send()
            .await
            .assured("the independent client reaches the index")
            .error_for_status()
            .assured("the provisioned index owns each ID")
            .json()
            .await
            .assured("the service replies with the original source");
        assert_eq!(answer["_source"], json!({"reading": expected}));
    }
    let automatic_rows = rows(&["ignored"], &[88])
        .project(&[0])
        .assured("an automatic create has only the document fields");
    let exact_bytes = b"{\"create\":{}}\n{\"reading\":88}\n".len();
    let mut automatic = ElasticsearchIndexEmitter::open(
        ElasticsearchIndexEmitterConfig {
            client: config,
            index: ElasticsearchIndexName::parse(&target)
                .assured("the same index accepts generated IDs"),
            projection: automatic_rows.schema(),
            document_id: false,
            batch: EmitterBatchPolicy {
                max_messages: 4_u32.try_into().assured("the message boundary is valid"),
                max_size: format!("{exact_bytes}B")
                    .parse()
                    .assured("the exact byte boundary is valid"),
            },
        },
        EmitterHost::leasing_client_places(host.clone(), places),
    )
    .await
    .assured("the connector can select server-generated IDs");
    automatic
        .verify_entity()
        .assured("a new emitter verifies its index")
        .await
        .assured("the destination accepts the projected fields");
    proxy.shorten_next_bulk_reply(0).await;
    let first = publish(&mut automatic, &automatic_rows).await;
    assert!(first.delivered.is_empty());
    assert_eq!(first.lost_in_flight.len(), 1);
    let resent = publish(&mut automatic, &automatic_rows).await;
    assert_eq!(resent.delivered.len(), 1);
    let oversized = rows(&["ignored"], &[888])
        .project(&[0])
        .assured("the oversized row keeps the configured schema");
    let oversize = publish(&mut automatic, &oversized).await;
    assert_eq!(oversize.rejected.len(), 1);
    assert!(oversize.infrastructure_error.is_none() && oversize.lost_in_flight.is_empty());
    scope
        .scope()
        .refresh(&target)
        .await
        .assured("the independent count can see both accepted creates");
    let copies: Value = reader
        .request(Method::POST, &[&target, "_count"])
        .json(&json!({"query":{"term":{"reading": 88}}}))
        .send()
        .await
        .assured("the independent reader can count the repeated document contents")
        .error_for_status()
        .assured("the independent reader can search this index")
        .json()
        .await
        .assured("Elasticsearch returned a count");
    assert_eq!(copies["count"], 2);
    let requests = proxy.observed_requests().await;
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.body == b"{\"create\":{}}\n{\"reading\":88}\n")
            .count(),
        2
    );
    assert!(
        !requests
            .iter()
            .any(|request| request.body == b"{\"create\":{}}\n{\"reading\":888}\n")
    );
    drop(automatic);
    assert!(
        requests
            .iter()
            .all(|request| request.authorization_scheme.as_deref() == Some("ApiKey"))
    );
    assert!(requests.iter().all(|request| {
        request.method == "GET"
            || (request.method == "POST"
                && request
                    .path_and_query
                    .starts_with(&format!("/{target}/_bulk?")))
    }));
    assert!(matches!(
        emitter.finish(Instant::now()).await,
        Ok(EmitterFinish::NothingHeld)
    ));
    drop(emitter);
    scope
        .close()
        .await
        .assured("the operator removes the scoped index and keys");
}

async fn publish_through_refusal(
    emitter: &mut ElasticsearchIndexEmitter,
    proxy: &FaultProxy,
) -> PerRecordOutcomeParts<EmitterRecordPosition> {
    proxy
        .script_next_bulk(ProxyAction::ServiceError {
            status: StatusCode::TOO_MANY_REQUESTS,
            body: json!({"status": 429, "error": {"type": "es_rejected_execution_exception"}}),
            received: None,
        })
        .await;
    publish(emitter, &rows(&["five"], &[5])).await
}

fn entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_owned(),
        value: value.to_owned(),
    }
}

fn writer_configuration(proxy: &FaultProxy, writer: &ApiKey) -> ResolvedClientConfig {
    let root = tempfile::tempdir().assured("the client resource mount is available");
    let key = root.path().join("key");
    writer
        .write_encoded(std::fs::File::create(&key).assured("the test mounts the key file"))
        .assured("the encoded credential is saved in the mount");
    let ca = root.path().join("ca.pem");
    std::fs::write(&ca, proxy.authority()).assured("the test mounts the trust anchor");
    let entries = [
        entry("endpoint", proxy.origin().as_str()),
        entry("connect_timeout_ms", "5000"),
        entry("timeout_ms", "15000"),
        entry("api_key_file", &key.to_string_lossy()),
        entry("tls_ca_file", &ca.to_string_lossy()),
    ];
    let aliases = BTreeMap::from([("identity".to_owned(), root.path().to_path_buf())]);
    ResolvedClientConfig {
        entries: entries.into(),
        mounts: Some(Arc::new(ClientResourceMounts::new(root, aliases))),
    }
}

fn stream_configuration(
    proxy: &FaultProxy,
    writer: &ApiKey,
    target: &str,
    shape: &RecordBatch,
) -> ElasticsearchDataStreamEmitterConfig {
    ElasticsearchDataStreamEmitterConfig {
        client: writer_configuration(proxy, writer),
        stream: ElasticsearchDataStreamName::parse(target).assured("the stream name is exact"),
        projection: shape.schema(),
        document_id: true,
        batch: EmitterBatchPolicy {
            max_messages: 4_u32.try_into().assured("the message boundary is valid"),
            max_size: "512KiB".parse().assured("the body boundary is valid"),
        },
    }
}

async fn writer_host() -> (FakeEmitterHost, PooledClientLease<ClientPlaces>) {
    let dns = DnsResolver::load(DnsConfiguration::system(), DnsSettings::default())
        .await
        .assured("the shared resolver is available");
    let executor =
        Executor::new(ExecutionConfig::default()).assured("the normal host has bounded capacity");
    let host = FakeEmitterHost::declaring(
        EmitterEntityCapabilities::of(ElasticsearchIndexEmitter::KIND).events,
    )
    .with_dns(dns)
    .with_executor(executor);
    let places = PooledClientLease::new(
        Arc::new(ClientPlaces::new(NonZeroU32::MIN)),
        FakePooledClientWaits::default(),
        (),
    );
    (host, places)
}

fn rows(ids: &[&str], values: &[i64]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 2] = [
        ("reading", StdArc::new(Int64Array::from(values.to_vec()))),
        ("_id", StdArc::new(StringArray::from(ids.to_vec()))),
    ];
    RecordBatch::try_from_iter(columns).assured("the fixture names each Arrow column")
}

async fn publish(
    emitter: &mut impl RowEmitter,
    batch: &RecordBatch,
) -> PerRecordOutcomeParts<EmitterRecordPosition> {
    let schema = batch.schema();
    let target_columns: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let selected_rows: Vec<_> = (0..batch.num_rows()).collect();
    emitter
        .publish(MappedEmitterRows {
            target_columns: &target_columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch,
                selected_rows: &selected_rows,
                occurred_at: actual_utc_now(),
                acknowledgements: None,
            }],
        })
        .await
        .into_parts()
}

fn stream_rows(ids: &[&str], timestamps: &[Option<i64>]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 2] = [
        (
            "@timestamp",
            StdArc::new(TimestampNanosecondArray::from(timestamps.to_vec())),
        ),
        ("_id", StdArc::new(StringArray::from(ids.to_vec()))),
    ];
    RecordBatch::try_from_iter(columns).assured("the fixture names each Arrow column")
}
