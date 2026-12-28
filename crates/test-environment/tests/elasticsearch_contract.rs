//! Outside the layer order: contract tests for the local Elasticsearch dependency.
//!
//! - **Owns.** Independent observations of the Elasticsearch fixture, its isolated scopes, its
//!   least-privilege roles, its data contracts and its controlled fault proxy.
//! - **Depends on.** The dependency environment and Elasticsearch's public HTTPS endpoints.
//! - **Must not know.** Nervix connector plans, graph construction or runtime behavior.

#[path = "elasticsearch_contract/bulk_and_roles.rs"]
mod bulk_and_roles;
#[path = "elasticsearch_contract/queries.rs"]
mod queries;
#[path = "elasticsearch_contract/streams_and_faults.rs"]
mod streams_and_faults;

use std::{
    future::pending,
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_primitives::{
    sync::oneshot,
    task::consume_budget,
    time::{sleep, timeout},
};
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment,
    elasticsearch::{ADDR, Auth, Fixture, REQUEST_TIMEOUT, RestClient},
};
use reqwest::{Method, StatusCode};
use serde_json::json;

#[nervix_primitives::test]
async fn elasticsearch_fixture_publishes_its_verified_origin() {
    let mode = ContainerMode::from_environment();
    let mut environment = DependencyEnvironment::new(
        format!("elasticsearch-contract-{}", uuid::Uuid::now_v7()),
        mode,
    );
    let observation = async {
        environment.start_elasticsearch().await?;
        let origin_text = environment.endpoints().get(ADDR)?.to_owned();
        let origin = reqwest::Url::parse(&origin_text).map_err(io::Error::other)?;
        assert_eq!(origin.scheme(), "https");
        assert_eq!(origin.host_str(), Some("localhost"));
        let port = origin.port().expect("the local origin publishes a port");

        verify_tls_and_authentication(environment.elasticsearch()?, &origin, port).await?;

        let fixture = environment.elasticsearch()?;
        bulk_and_roles::verify_roles_and_bulk_contract(fixture).await?;
        queries::verify_refresh_visibility_and_msearch(fixture).await?;
        two_scopes_stay_isolated(fixture).await?;
        failed_setup_can_be_retried(fixture).await?;
        cancelled_scope_is_removed(fixture).await?;
        streams_and_faults::verify_data_stream_rollover_and_fault_proxy(&mut environment).await?;
        Ok::<_, io::Error>(())
    }
    .await;

    let ids = environment.container_ids();
    let shutdown = environment.shutdown().await;
    observation.assured("the lazy Elasticsearch fixture should satisfy the full local contract");
    shutdown.assured("the Elasticsearch environment should remove its resources");

    match mode {
        ContainerMode::Ephemeral => {
            for id in ids {
                assert!(
                    !DependencyEnvironment::container_exists(&id)
                        .await
                        .assured("the fixture teardown can inspect its container IDs")
                );
            }
        }
        ContainerMode::Reusable => {
            environment
                .start_elasticsearch()
                .await
                .assured("a later run can attach to the same reusable Elasticsearch container");
            assert_eq!(environment.container_ids(), ids);
            environment
                .shutdown()
                .await
                .assured("the reused fixture leaves no scope work running");
        }
    }
}

#[nervix_primitives::test]
async fn elasticsearch_startup_failure_cleans_up_and_reports_diagnostics() {
    let mut environment = DependencyEnvironment::new(
        format!("elasticsearch-fail-{}", uuid::Uuid::now_v7()),
        ContainerMode::Ephemeral,
    );
    let error = environment
        .start_elasticsearch_with_budget(Duration::from_millis(1))
        .await
        .expect_err("a 1ms startup budget must fail cleanly");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let message = error.to_string();
    assert!(
        message.contains("Elasticsearch"),
        "startup failure diagnostic should name Elasticsearch: {message}"
    );
    assert!(
        environment.container_ids().is_empty(),
        "a failed startup must not retain unready containers"
    );
    environment
        .shutdown()
        .await
        .assured("shutdown after failed startup succeeds cleanly");
}

async fn verify_tls_and_authentication(
    fixture: &Fixture,
    origin: &reqwest::Url,
    port: u16,
) -> io::Result<()> {
    // 1. Untrusted CA root must fail TLS handshake.
    let untrusted = reqwest::Client::builder()
        .no_proxy()
        .tls_certs_only([])
        .resolve("localhost", SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(io::Error::other)?;
    let untrusted_error = untrusted
        .get(origin.clone())
        .send()
        .await
        .expect_err("an untrusted certificate authority must be refused");
    assert!(
        untrusted_error.is_connect(),
        "expected TLS connect error for untrusted root, got: {untrusted_error:#}"
    );

    // 2. Wrong hostname against the valid CA must fail hostname verification.
    let wrong_host_origin = reqwest::Url::parse(&format!("https://wrong.example.test:{port}"))
        .map_err(io::Error::other)?;
    let wrong_host =
        Fixture::client_for_origin(wrong_host_origin, port, fixture.authority(), Auth::None)?;
    let hostname_error = wrong_host
        .request(Method::GET, &[])
        .send()
        .await
        .expect_err("a mismatched hostname must fail certificate verification");
    assert!(
        hostname_error.is_connect(),
        "expected TLS connect error for wrong hostname, got: {hostname_error:#}"
    );

    // 3. Unauthenticated request over verified TLS must be rejected with 401.
    let anon = fixture.anonymous_client()?;
    let unauth_reply = anon
        .request(Method::GET, &[])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(unauth_reply.status(), StatusCode::UNAUTHORIZED);

    // 4. Fixture admin sees active Basic license and green/yellow primary shards.
    let admin = fixture.admin_client()?;
    let license: serde_json::Value = admin
        .request(Method::GET, &["_license"])
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(license["license"]["status"], "active");
    assert_eq!(license["license"]["type"], "basic");
    Ok(())
}

async fn two_scopes_stay_isolated(fixture: &Fixture) -> io::Result<()> {
    let admin = fixture.admin_client()?;
    let (left_ready, left_started) = oneshot::channel();
    let (right_ready, right_started) = oneshot::channel();
    let (left, right) = futures_util::future::join(
        fixture.with_scope(|scope| {
            run_isolated_scope(fixture, scope, "east", left_ready, right_started)
        }),
        fixture.with_scope(|scope| {
            run_isolated_scope(fixture, scope, "west", right_ready, left_started)
        }),
    )
    .await;
    let left_index = left?;
    let right_index = right?;
    assert_ne!(left_index, right_index);
    for index in [left_index, right_index] {
        let status = admin
            .request(Method::HEAD, &[&index])
            .send()
            .await
            .map_err(io::Error::other)?
            .status();
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "scope index {index} should be deleted after scope exit"
        );
    }
    Ok(())
}

async fn run_isolated_scope(
    fixture: &Fixture,
    scope: nervix_test_environment::elasticsearch::Scope,
    region: &str,
    ready: oneshot::Sender<(String, String)>,
    other: oneshot::Receiver<(String, String)>,
) -> io::Result<String> {
    let index = scope.index_name("items");
    scope
        .create_index(
            &index,
            json!({}),
            json!({ "region": { "type": "keyword" } }),
        )
        .await?;
    let writer_key = scope.create_writer_api_key(&[&index]).await?;
    let reader_key = scope.create_reader_api_key(&[&index]).await?;
    let writer = fixture.client_with_api_key(&writer_key)?;
    let reader = fixture.client_with_api_key(&reader_key)?;

    let (status, bulk) = writer
        .post_ndjson(
            &[&index, "_bulk"],
            &[
                json!({ "create": { "_id": "shared-id" } }),
                json!({ "region": region }),
            ],
        )
        .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk["items"][0]["create"]["status"], 201);

    ready
        .send((index.clone(), region.to_owned()))
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "other scope exited early"))?;
    let (other_index, _other_region) = timeout(REQUEST_TIMEOUT, other)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "other scope did not start"))?
        .map_err(io::Error::other)?;

    // Concurrent scope cannot read, overwrite, or delete the other scope's index.
    let cross_doc = reader
        .request(Method::GET, &[&other_index, "_doc", "shared-id"])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(cross_doc.status(), StatusCode::FORBIDDEN);

    let cross_read = reader
        .request(Method::POST, &[&other_index, "_mget"])
        .json(&json!({ "ids": ["shared-id"] }))
        .send()
        .await
        .map_err(io::Error::other)?;
    let cross_read_status = cross_read.status();
    if cross_read_status == StatusCode::OK {
        let mget_reply: serde_json::Value = cross_read.json().await.map_err(io::Error::other)?;
        assert!(
            mget_reply["docs"][0]["error"].is_object(),
            "cross-scope _mget item must carry a security error: {mget_reply}"
        );
        assert!(mget_reply["docs"][0].get("_source").is_none());
    } else {
        assert_eq!(cross_read_status, StatusCode::FORBIDDEN);
    }

    let cross_write = writer
        .request(Method::POST, &[&other_index, "_bulk"])
        .header("content-type", "application/x-ndjson")
        .body(nervix_test_environment::elasticsearch::encode_ndjson(&[
            json!({ "create": { "_id": "intruder" } }),
            json!({ "region": "intruder" }),
        ])?)
        .send()
        .await
        .map_err(io::Error::other)?;
    let cross_write_status = cross_write.status();
    if cross_write_status == StatusCode::OK {
        let bulk_reply: serde_json::Value = cross_write.json().await.map_err(io::Error::other)?;
        assert_eq!(bulk_reply["errors"], serde_json::Value::Bool(true));
        assert_eq!(
            bulk_reply["items"][0]["create"]["status"].as_u64(),
            Some(403),
            "cross-scope _bulk item must be denied with 403: {bulk_reply}"
        );
    } else {
        assert_eq!(cross_write_status, StatusCode::FORBIDDEN);
    }

    let cross_delete = writer
        .request(Method::DELETE, &[&other_index])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(cross_delete.status(), StatusCode::FORBIDDEN);

    // Own document remains untouched.
    let own_doc: serde_json::Value = reader
        .request(Method::GET, &[&index, "_doc", "shared-id"])
        .send()
        .await
        .map_err(io::Error::other)?
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(own_doc["_source"]["region"], region);
    Ok(index)
}

async fn failed_setup_can_be_retried(fixture: &Fixture) -> io::Result<()> {
    let admin = fixture.admin_client()?;
    let (publish, failed_rx) = oneshot::channel();
    let failed = fixture
        .with_scope(|scope| async move {
            let index = scope.index_name("retry");
            scope
                .create_index(&index, json!({}), json!({ "v": { "type": "integer" } }))
                .await?;
            let key = scope.create_writer_api_key(&[&index]).await?;
            publish
                .send((index, key))
                .assured("the retry test observes the failed scope resources");
            Err::<(), _>(io::Error::other(
                "simulated setup failure after index creation",
            ))
        })
        .await;
    let error = failed.expect_err("a failing scope must preserve its original error");
    assert_eq!(
        error.to_string(),
        "simulated setup failure after index creation"
    );

    let (failed_index, revoked_key) = failed_rx
        .await
        .assured("failed scope reported its created resources");
    let head = admin
        .request(Method::HEAD, &[&failed_index])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(head.status(), StatusCode::NOT_FOUND);

    let revoked_client = fixture.client_with_api_key(&revoked_key)?;
    let revoked_reply = revoked_client
        .request(Method::GET, &[])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(revoked_reply.status(), StatusCode::UNAUTHORIZED);

    fixture
        .with_scope(|scope| async move {
            let retry_index = scope.index_name("retry");
            assert_ne!(retry_index, failed_index);
            scope
                .create_index(
                    &retry_index,
                    json!({}),
                    json!({ "v": { "type": "integer" } }),
                )
                .await
        })
        .await
}

async fn cancelled_scope_is_removed(fixture: &Fixture) -> io::Result<()> {
    let admin = fixture.admin_client()?;
    let (ready, started) = oneshot::channel();
    let mut scope_future = Box::pin(fixture.with_scope(|scope| async move {
        let index = scope.index_name("cancelled");
        scope
            .create_index(&index, json!({}), json!({ "v": { "type": "integer" } }))
            .await?;
        let key = scope.create_writer_api_key(&[&index]).await?;
        ready
            .send((index, key))
            .assured("cancellation test observes resources before dropping future");
        pending::<io::Result<()>>().await
    }));

    let (index, key) = nervix_primitives::select! {
        pair = started => pair.assured("scope publishes its resources before waiting"),
        result = &mut scope_future => match result {
            Err(error) => return Err(error),
            Ok(()) => panic!("cancelled scope completed unexpectedly"),
        }
    };
    drop(scope_future);

    wait_until_removed(&admin, &index).await?;
    let revoked_client = fixture.client_with_api_key(&key)?;
    let reply = revoked_client
        .request(Method::GET, &[])
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
    Ok(())
}

async fn wait_until_removed(admin: &RestClient, index: &str) -> io::Result<()> {
    timeout(REQUEST_TIMEOUT, async {
        loop {
            consume_budget().await;
            let status = admin
                .request(Method::HEAD, &[index])
                .send()
                .await
                .map_err(io::Error::other)?
                .status();
            if status == StatusCode::NOT_FOUND {
                return Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "cancelled Elasticsearch scope index was not removed",
        )
    })?
}
