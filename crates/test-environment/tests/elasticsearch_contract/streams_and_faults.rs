//! Standard data stream rollover, lost-reply replay observations, and controlled fault proxy tests.

use std::io;

use meticulous::ResultExt as _;
use nervix_primitives::{sync::oneshot, task::spawn, time::timeout};
use nervix_test_environment::{
    DependencyEnvironment,
    elasticsearch::{
        Fixture, REQUEST_TIMEOUT,
        peer::{DelayStage, ProxyAction, ReplyTime},
    },
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

pub async fn verify_data_stream_rollover_and_fault_proxy(
    environment: &mut DependencyEnvironment,
) -> io::Result<()> {
    verify_data_stream_rollover(environment.elasticsearch()?).await?;
    verify_lost_reply_and_fault_proxy(environment).await?;
    Ok(())
}

async fn verify_data_stream_rollover(fixture: &Fixture) -> io::Result<()> {
    fixture
        .with_scope(|scope| async move {
            let stream = scope.data_stream_name("events");
            let template = scope.template_name("events");
            scope
                .create_data_stream(
                    &stream,
                    &template,
                    json!({
                        "device": { "type": "keyword" },
                        "seq": { "type": "integer" }
                    }),
                )
                .await?;

            let writer_key = scope.create_writer_api_key(&[&stream]).await?;
            let reader_key = scope.create_reader_api_key(&[&stream]).await?;
            let writer = fixture.client_with_api_key(&writer_key)?;
            let reader = fixture.client_with_api_key(&reader_key)?;
            let admin = fixture.admin_client()?;

            // Mixed bulk create on data stream:
            // 0: valid entry with supplied ID and date_nanos @timestamp -> 201
            // 1: missing @timestamp between accepted entries -> 400
            // 2: valid entry -> 201
            // 3: conflicting ID before rollover -> 409
            let (status, bulk) = writer
                .post_ndjson(
                    &[&stream, "_bulk"],
                    &[
                        json!({ "create": { "_id": "event-1" } }),
                        json!({ "@timestamp": "2026-12-27T18:00:00.000000001Z", "device": "d1", "seq": 1 }),
                        json!({ "create": { "_id": "event-missing-ts" } }),
                        json!({ "device": "d2", "seq": 2 }),
                        json!({ "create": { "_id": "event-2" } }),
                        json!({ "@timestamp": "2026-12-27T18:00:01.000000002Z", "device": "d3", "seq": 3 }),
                        json!({ "create": { "_id": "event-1" } }),
                        json!({ "@timestamp": "2026-12-27T18:00:02.000000003Z", "device": "d1", "seq": 99 }),
                    ],
                )
                .await?;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(bulk["errors"], Value::Bool(true));
            let statuses: Vec<u64> = bulk["items"]
                .as_array()
                .expect("stream bulk items")
                .iter()
                .map(|item| item["create"]["status"].as_u64().expect("item status"))
                .collect();
            assert_eq!(statuses, vec![201, 400, 201, 409]);

            // Trigger rollover in fixture setup, then create again with the same ID "event-1".
            let rollover = scope.rollover_data_stream(&stream).await?;
            assert_eq!(rollover["rolled_over"], Value::Bool(true));

            let (post_rollover_status, post_rollover_bulk) = writer
                .post_ndjson(
                    &[&stream, "_bulk"],
                    &[
                        json!({ "create": { "_id": "event-1" } }),
                        json!({ "@timestamp": "2026-12-27T18:05:00.123456789Z", "device": "d1", "seq": 100 }),
                    ],
                )
                .await?;
            assert_eq!(post_rollover_status, StatusCode::OK);
            assert_eq!(post_rollover_bulk["errors"], Value::Bool(false));
            assert_eq!(post_rollover_bulk["items"][0]["create"]["status"], 201);

            scope.refresh(&stream).await?;
            let description = scope.describe_data_stream(&stream).await?;
            let backing = description["data_streams"][0]["indices"]
                .as_array()
                .expect("backing indices array");
            assert_eq!(backing.len(), 2);
            let first_backing = backing[0]["index_name"].as_str().expect("first backing index");
            let second_backing = backing[1]["index_name"].as_str().expect("second backing index");
            assert_ne!(first_backing, second_backing);

            // Independently verify both backing documents with the same ID across the rollover.
            let first_doc: Value = admin
                .request(Method::GET, &[first_backing, "_doc", "event-1"])
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(first_doc["found"], Value::Bool(true));
            assert_eq!(first_doc["_source"]["seq"], 1);
            assert_eq!(
                first_doc["_source"]["@timestamp"],
                "2026-12-27T18:00:00.000000001Z"
            );

            let second_doc: Value = admin
                .request(Method::GET, &[second_backing, "_doc", "event-1"])
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(second_doc["found"], Value::Bool(true));
            assert_eq!(second_doc["_source"]["seq"], 100);
            assert_eq!(
                second_doc["_source"]["@timestamp"],
                "2026-12-27T18:05:00.123456789Z"
            );

            // Reader sees all three accepted documents through the data stream.
            let search: Value = reader
                .request(Method::POST, &[&stream, "_search"])
                .json(&json!({
                    "track_total_hits": true,
                    "sort": [{ "seq": "asc" }],
                    "query": { "match_all": {} }
                }))
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            let seqs: Vec<i64> = search["hits"]["hits"]
                .as_array()
                .expect("stream hits")
                .iter()
                .map(|hit| hit["_source"]["seq"].as_i64().expect("seq"))
                .collect();
            assert_eq!(seqs, vec![1, 3, 100]);
            Ok(())
        })
        .await
}

async fn verify_lost_reply_and_fault_proxy(
    environment: &mut DependencyEnvironment,
) -> io::Result<()> {
    let (supplied_accepted_tx, supplied_accepted_rx) = oneshot::channel();
    let (supplied_drop_tx, supplied_drop_rx) = oneshot::channel();
    let (generated_accepted_tx, generated_accepted_rx) = oneshot::channel();
    let (generated_drop_tx, generated_drop_rx) = oneshot::channel();
    let (delay_received_tx, delay_received_rx) = oneshot::channel();
    let (delay_release_tx, delay_release_rx) = oneshot::channel();

    let proxy = environment
        .start_elasticsearch_fault_proxy(vec![
            // 0: Supplied ID lost reply after acceptance
            ProxyAction::DropAfterAcceptance {
                accepted: supplied_accepted_tx,
                release_drop: Some(supplied_drop_rx),
            },
            // 1: Replay supplied ID -> 409
            ProxyAction::Forward { received: None },
            // 2: Generated ID lost reply after acceptance
            ProxyAction::DropAfterAcceptance {
                accepted: generated_accepted_tx,
                release_drop: Some(generated_drop_rx),
            },
            // 3: Replay generated ID -> 201 (second copy)
            ProxyAction::Forward { received: None },
            // 4: Incomplete item array (2 stored, 1 returned)
            ProxyAction::IncompleteBulkItems {
                keep_items: 1,
                received: None,
            },
            // 5: Real upstream bulk item failure must NOT be truncated or turned into success
            ProxyAction::IncompleteBulkItems {
                keep_items: 1,
                received: None,
            },
            // 6: Controlled delay before replying
            ProxyAction::Delay {
                stage: DelayStage::AfterForward,
                timing: ReplyTime::OnRelease(delay_release_rx),
                received: Some(delay_received_tx),
            },
            // 7: Controlled service error (503) without reaching upstream
            ProxyAction::ServiceError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                body: json!({
                    "error": { "type": "circuit_breaking_exception", "reason": "injected busy" },
                    "status": 503
                }),
                received: None,
            },
        ])
        .await?;

    let fixture = environment.elasticsearch()?;
    let proxy_origin = proxy.origin().clone();
    let proxy_port = proxy.port();
    let proxy_authority = proxy.authority().to_vec();

    let index = fixture
        .with_scope(|scope| async move {
            let index = scope.index_name("faults");
            scope
                .create_index(
                    &index,
                    json!({}),
                    json!({
                        "kind": { "type": "keyword" },
                        "seq": { "type": "integer" }
                    }),
                )
                .await?;
            let writer_key = scope.create_writer_api_key(&[&index]).await?;
            let reader_key = scope.create_reader_api_key(&[&index]).await?;
            let proxy_writer = Fixture::client_for_origin(
                proxy_origin,
                proxy_port,
                &proxy_authority,
                writer_key.to_auth(),
            )?;
            let reader = fixture.client_with_api_key(&reader_key)?;

            // 0 & 1: Supplied ID — close writer without consuming its answer AFTER independent
            // reader observes the stored document, then replay and assert 409.
            let supplied_lines = vec![
                json!({ "create": { "_id": "lost-supplied-1" } }),
                json!({ "kind": "supplied", "seq": 1 }),
            ];
            let writer_clone = proxy_writer.clone();
            let index_clone = index.clone();
            let lines_clone = supplied_lines.clone();
            let write_task = spawn(async move {
                writer_clone
                    .post_ndjson(&[&index_clone, "_bulk"], &lines_clone)
                    .await
            });
            timeout(REQUEST_TIMEOUT, supplied_accepted_rx)
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "proxy did not accept supplied write",
                    )
                })?
                .map_err(io::Error::other)?;
            let before_drop: Value = reader
                .request(Method::GET, &[&index, "_doc", "lost-supplied-1"])
                .send()
                .await
                .map_err(io::Error::other)?
                .error_for_status()
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(before_drop["found"], Value::Bool(true));
            assert_eq!(before_drop["_source"]["seq"], 1);
            supplied_drop_tx
                .send(())
                .assured("proxy waits for reader observation before closing writer");
            let lost_result = write_task.await.assured("writer task joins cleanly");
            assert!(
                lost_result.is_err(),
                "dropped connection after acceptance must fail the writer call"
            );

            let (replay_status, replay_body) = proxy_writer
                .post_ndjson(&[&index, "_bulk"], &supplied_lines)
                .await?;
            assert_eq!(replay_status, StatusCode::OK);
            assert_eq!(replay_body["errors"], Value::Bool(true));
            assert_eq!(replay_body["items"][0]["create"]["status"], 409);

            // 2 & 3: Generated ID — close writer without consuming answer AFTER independent reader
            // observes the stored document, then replay and assert 201 (two stored copies).
            let generated_lines = vec![
                json!({ "create": {} }),
                json!({ "kind": "generated", "seq": 7 }),
            ];
            let writer_clone = proxy_writer.clone();
            let index_clone = index.clone();
            let lines_clone = generated_lines.clone();
            let gen_task = spawn(async move {
                writer_clone
                    .post_ndjson(&[&index_clone, "_bulk"], &lines_clone)
                    .await
            });
            timeout(REQUEST_TIMEOUT, generated_accepted_rx)
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "proxy did not accept generated write",
                    )
                })?
                .map_err(io::Error::other)?;
            scope.refresh(&index).await?;
            let before_gen_replay = count_by_kind(&reader, &index, "generated").await?;
            assert_eq!(before_gen_replay, 1);
            generated_drop_tx
                .send(())
                .assured("proxy waits for reader observation before closing generated writer");
            let gen_lost = gen_task
                .await
                .assured("generated writer task joins cleanly");
            assert!(gen_lost.is_err());

            let (gen_replay_status, gen_replay_body) = proxy_writer
                .post_ndjson(&[&index, "_bulk"], &generated_lines)
                .await?;
            assert_eq!(gen_replay_status, StatusCode::OK);
            assert_eq!(gen_replay_body["errors"], Value::Bool(false));
            assert_eq!(gen_replay_body["items"][0]["create"]["status"], 201);
            scope.refresh(&index).await?;
            let after_gen_replay = count_by_kind(&reader, &index, "generated").await?;
            assert_eq!(after_gen_replay, 2);

            // 4: Incomplete item array — 2 valid writes stored, proxy returns only 1 item.
            let (inc_status, inc_body) = proxy_writer
                .post_ndjson(
                    &[&index, "_bulk"],
                    &[
                        json!({ "create": { "_id": "inc-1" } }),
                        json!({ "kind": "incomplete", "seq": 11 }),
                        json!({ "create": { "_id": "inc-2" } }),
                        json!({ "kind": "incomplete", "seq": 12 }),
                    ],
                )
                .await?;
            assert_eq!(inc_status, StatusCode::OK);
            assert_eq!(inc_body["items"].as_array().map(Vec::len), Some(1));
            scope.refresh(&index).await?;
            assert_eq!(count_by_kind(&reader, &index, "incomplete").await?, 2);

            // 5: Never turn a real failure into a success — real 400 item is relayed intact.
            let (real_err_status, real_err_body) = proxy_writer
                .post_ndjson(
                    &[&index, "_bulk"],
                    &[
                        json!({ "create": { "_id": "err-ok" } }),
                        json!({ "kind": "err-check", "seq": 20 }),
                        json!({ "create": { "_id": "err-bad" } }),
                        json!({ "kind": "err-check", "seq": "not-an-integer" }),
                    ],
                )
                .await?;
            assert_eq!(real_err_status, StatusCode::OK);
            assert_eq!(real_err_body["errors"], Value::Bool(true));
            assert_eq!(real_err_body["items"].as_array().map(Vec::len), Some(2));
            assert_eq!(real_err_body["items"][1]["create"]["status"], 400);

            // 6: Deterministic delay before reply.
            let writer_clone = proxy_writer.clone();
            let index_clone = index.clone();
            let delay_task = spawn(async move {
                writer_clone
                    .post_ndjson(
                        &[&index_clone, "_bulk"],
                        &[
                            json!({ "create": { "_id": "delayed-1" } }),
                            json!({ "kind": "delayed", "seq": 30 }),
                        ],
                    )
                    .await
            });
            timeout(REQUEST_TIMEOUT, delay_received_rx)
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "delayed write did not reach proxy")
                })?
                .map_err(io::Error::other)?;
            delay_release_tx
                .send(())
                .assured("test releases delayed proxy reply");
            let (delay_status, delay_body) =
                delay_task.await.assured("delayed writer joins cleanly")?;
            assert_eq!(delay_status, StatusCode::OK);
            assert_eq!(delay_body["items"][0]["create"]["status"], 201);

            // 7: Injected 503 service error does not reach Elasticsearch.
            let (err_status, err_body) = proxy_writer
                .post_ndjson(
                    &[&index, "_bulk"],
                    &[
                        json!({ "create": { "_id": "never-stored" } }),
                        json!({ "kind": "injected-503", "seq": 40 }),
                    ],
                )
                .await?;
            assert_eq!(err_status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(err_body["status"], 503);
            let absent: Value = reader
                .request(Method::GET, &[&index, "_doc", "never-stored"])
                .send()
                .await
                .map_err(io::Error::other)?
                .json()
                .await
                .map_err(io::Error::other)?;
            assert_eq!(absent["found"], Value::Bool(false));

            Ok(index)
        })
        .await?;

    let observed = proxy.close().await?;
    assert_eq!(observed.len(), 8);
    assert!(observed.iter().all(|req| {
        req.method == "POST"
            && req.path_and_query == format!("/{index}/_bulk")
            && req.authorization_scheme.as_deref() == Some("ApiKey")
    }));
    Ok(())
}

async fn count_by_kind(
    reader: &nervix_test_environment::elasticsearch::RestClient,
    index: &str,
    kind: &str,
) -> io::Result<u64> {
    let reply: Value = reader
        .request(Method::POST, &[index, "_count"])
        .json(&json!({ "query": { "term": { "kind": kind } } }))
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    reply["count"]
        .as_u64()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing count in _count reply"))
}
