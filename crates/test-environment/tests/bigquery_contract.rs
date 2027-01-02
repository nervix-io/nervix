//! Outside the layer order: contract tests for the local BigQuery dependency.
//!
//! - **Owns.** Independent observations of the BigQuery fixture and its test data.
//! - **Depends on.** The dependency environment and BigQuery's public test endpoints.
//! - **Must not know.** Nervix connector plans, graph construction or runtime behavior.

#[path = "bigquery_contract/rest.rs"]
mod rest;
#[path = "bigquery_contract/scripted.rs"]
mod scripted;
#[path = "bigquery_contract/write.rs"]
mod write;

use std::{future::pending, io};

use meticulous::ResultExt as _;
use nervix_primitives::{
    sync::oneshot,
    task::consume_budget,
    time::{sleep, timeout},
};
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment,
    bigquery::{Fixture, LOCATION, REQUEST_TIMEOUT, REST_ADDR, RestClient, WRITE_ADDR},
};
use reqwest::{Method, StatusCode};
use serde_json::json;

#[nervix_primitives::test]
async fn bigquery_fixture_publishes_its_verified_origins() {
    let mode = ContainerMode::from_environment();
    let mut environment =
        DependencyEnvironment::new(format!("bigquery-contract-{}", uuid::Uuid::now_v7()), mode);
    let observation = async {
        environment.start_bigquery().await?;
        for key in [REST_ADDR, WRITE_ADDR] {
            let origin =
                reqwest::Url::parse(environment.endpoints().get(key)?).map_err(io::Error::other)?;
            assert_eq!(origin.scheme(), "https");
            assert_eq!(origin.host_str(), Some("127.0.0.1"));
        }
        let fixture = environment.bigquery()?;
        let untrusted = reqwest::Client::builder()
            .no_proxy()
            .tls_certs_only([])
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;
        let wrong_trust = untrusted
            .get(environment.endpoints().get(REST_ADDR)?)
            .send()
            .await
            .expect_err("the local fixture must refuse requests without its trust root");
        assert!(
            wrong_trust.is_connect(),
            "unexpected failure for the untrusted connection: {wrong_trust:#}"
        );

        let setup = fixture.rest()?;
        let reader = fixture.rest()?;
        let observe = &reader;
        let provision = &setup;
        fixture
            .with_dataset(|dataset| async move {
                let info =
                    rest::json_response(observe.request(Method::GET, &["datasets", &dataset]))
                        .await?;
                assert_eq!(info["location"], LOCATION);
                rest::lookups_and_jobs(provision, observe, &dataset).await?;
                rest::collection_shapes(observe).await?;
                write::default_stream(fixture, provision, observe, &dataset).await?;
                write::long_stream(fixture, provision, observe, &dataset).await?;
                write::work_at_the_same_time(fixture, provision, observe, &dataset).await
            })
            .await?;
        two_scopes_stay_isolated(fixture, &reader).await?;
        failed_setup_can_be_retried(fixture, &reader).await?;
        cancelled_scope_is_removed(fixture, &reader).await?;
        Ok::<_, io::Error>(())
    }
    .await;
    let ids = environment.container_ids();
    let shutdown = environment.shutdown().await;
    observation.assured("the lazy BigQuery fixture should publish both verified local origins");
    shutdown.assured("the fresh BigQuery environment should remove its resources");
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
                .start_bigquery()
                .await
                .assured("a later scope can attach to the same local fixture");
            assert_eq!(environment.container_ids(), ids);
            environment
                .shutdown()
                .await
                .assured("the reused fixture leaves no dataset work running");
        }
    }
}

async fn failed_setup_can_be_retried(fixture: &Fixture, reader: &RestClient) -> io::Result<()> {
    let (publish, failed_dataset) = oneshot::channel();
    let failed = fixture
        .with_dataset(|dataset| async move {
            rest::create_table(
                reader,
                &dataset,
                "retry_table",
                json!([{"name":"first_attempt","type":"STRING"}]),
            )
            .await?;
            publish
                .send(dataset)
                .assured("the test observes the failed attempt's dataset");
            Err::<(), _>(io::Error::other(
                "fixture setup failed after creating a table",
            ))
        })
        .await;
    let error = failed.expect_err("a failing attempt must preserve its original error");
    assert_eq!(
        error.to_string(),
        "fixture setup failed after creating a table"
    );
    let failed_dataset = failed_dataset
        .await
        .assured("the first attempt recorded its dataset");
    assert_eq!(
        rest::status(reader.request(Method::GET, &["datasets", &failed_dataset])).await?,
        StatusCode::NOT_FOUND
    );
    fixture
        .with_dataset(|dataset| async move {
            assert_ne!(dataset, failed_dataset);
            rest::create_table(
                reader,
                &dataset,
                "retry_table",
                json!([{"name":"second_attempt","type":"STRING"}]),
            )
            .await
        })
        .await
}

async fn two_scopes_stay_isolated(fixture: &Fixture, reader: &RestClient) -> io::Result<()> {
    let (left_ready, left_started) = oneshot::channel();
    let (right_ready, right_started) = oneshot::channel();
    let (left, right) = futures_util::future::join(
        fixture.with_dataset(|dataset| {
            scope_probe(reader, dataset, "east", left_ready, right_started)
        }),
        fixture.with_dataset(|dataset| {
            scope_probe(reader, dataset, "west", right_ready, left_started)
        }),
    )
    .await;
    let left = left?;
    let right = right?;
    assert_ne!(left, right);
    for dataset in [left, right] {
        assert_eq!(
            rest::status(reader.request(Method::GET, &["datasets", &dataset])).await?,
            StatusCode::NOT_FOUND
        );
    }
    Ok(())
}

async fn scope_probe(
    reader: &RestClient,
    dataset: String,
    column: &str,
    ready: oneshot::Sender<()>,
    other: oneshot::Receiver<()>,
) -> io::Result<String> {
    rest::create_table(
        reader,
        &dataset,
        "same_table",
        json!([{"name": column, "type": "STRING"}]),
    )
    .await?;
    ready.send(()).map_err(|()| {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            "the other BigQuery scope ended before isolation was checked",
        )
    })?;
    timeout(REQUEST_TIMEOUT, other)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "the other BigQuery dataset scope did not become ready",
            )
        })?
        .map_err(io::Error::other)?;
    let table = rest::json_response(
        reader.request(Method::GET, &["datasets", &dataset, "tables", "same_table"]),
    )
    .await?;
    assert_eq!(table["schema"]["fields"][0]["name"], column);
    Ok(dataset)
}

async fn cancelled_scope_is_removed(fixture: &Fixture, reader: &RestClient) -> io::Result<()> {
    let (ready, started) = oneshot::channel();
    let mut scope = Box::pin(fixture.with_dataset(|dataset| async move {
        ready
            .send(dataset)
            .assured("the cancellation test waits for the dataset ID");
        pending::<io::Result<()>>().await
    }));
    let dataset = nervix_primitives::select! {
        dataset = started => dataset.assured("the scope publishes its dataset before waiting"),
        result = &mut scope => match result {
            Err(error) => return Err(error),
            Ok(()) => panic!("the scope finished before cancellation"),
        },
    };
    drop(scope);
    timeout(REQUEST_TIMEOUT, async {
        loop {
            consume_budget().await;
            if rest::status(reader.request(Method::GET, &["datasets", &dataset])).await?
                == StatusCode::NOT_FOUND
            {
                return Ok(());
            }
            sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "the cancelled BigQuery dataset was not removed",
        )
    })?
}
