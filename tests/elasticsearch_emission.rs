//! Public writer scenarios with an independent, scoped Elasticsearch reader.
//!
//! Layer: test harness.
//! - **Owns.** The provisioned index, writer resource, controlled HTTPS replies and readback.
//! - **Depends on.** The scenario world and secured Elasticsearch dependency fixture.
//! - **Must not know.** Nervix's document encoding, outcome parser or acknowledgement bookkeeping.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "owns observations of the real Elasticsearch service"
    )
)]

use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Write as _},
    path::PathBuf,
};

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_test_environment::elasticsearch::{
    ApiKey, Fixture, OpenScope, RestClient,
    peer::{DelayStage, FaultProxy, ProxyAction, ReplyTime},
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::{ScenarioWorld, docstring, initialize_scenario_identity, scenario_fixture_root};

pub(super) struct ElasticsearchIndex {
    fixture: Fixture,
    scope: OpenScope,
    original_writer: ApiKey,
    index: String,
    proxy: FaultProxy,
    reader: RestClient,
}

impl fmt::Debug for ElasticsearchIndex {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ElasticsearchIndex")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

impl ElasticsearchIndex {
    pub(super) async fn close(self) -> io::Result<()> {
        let proxy_outcome = self.proxy.close().await;
        let scope_outcome = self.scope.close().await;
        proxy_outcome.and(scope_outcome)
    }
}

#[given("an Elasticsearch index and its scoped writer resource are ready")]
async fn given_elasticsearch_index(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    world
        .dependencies
        .start_elasticsearch(&world.test_id)
        .await
        .assured("the pinned, secured Elasticsearch dependency starts");
    let (fixture, proxy) = world
        .dependencies
        .elasticsearch_fixture()
        .await
        .assured("the controlled Elasticsearch HTTPS proxy starts");
    let authority = proxy.authority().to_vec();
    let scope = fixture.open_scope();
    let index = scope.scope().index_name("readings");
    scope
        .scope()
        .create_index(
            &index,
            json!({"number_of_replicas": 1}),
            json!({"device": {"type": "keyword"}, "reading": {"type": "long"}}),
        )
        .await
        .assured("the operator provisions the index before the graph starts");
    let writer = scope
        .scope()
        .create_writer_api_key(&[&index])
        .await
        .assured("the fixture grants the writer only its index privileges");
    let reader_key = scope
        .scope()
        .create_reader_api_key(&[&index])
        .await
        .assured("the fixture grants an independent reader only its index privileges");
    let reader = fixture
        .client_with_api_key(&reader_key)
        .assured("the reader connects to the real fixture with verified HTTPS");
    let directory = scenario_fixture_root(world)
        .await
        .join("elasticsearch-identity");
    write_identity(directory.clone(), authority, Some(writer.clone())).await;
    world
        .placeholders
        .insert("es_identity".to_owned(), directory.display().to_string());
    world
        .placeholders
        .insert("es_index".to_owned(), index.clone());
    world
        .placeholders
        .insert("es_origin".to_owned(), proxy.origin().to_string());
    world.elasticsearch_emission = Some(ElasticsearchIndex {
        fixture,
        scope,
        original_writer: writer,
        index,
        proxy,
        reader,
    });
}

async fn write_identity(directory: PathBuf, authority: Vec<u8>, key: Option<ApiKey>) {
    crate::common::runner_offload::off_the_runner(move || -> io::Result<()> {
        std::fs::create_dir(&directory)?;
        std::fs::write(directory.join("ca.pem"), authority)?;
        let mut credentials = tempfile::NamedTempFile::new_in(&directory)?;
        match key {
            Some(key) => key.write_encoded(&mut credentials)?,
            None => credentials.write_all(b"invalid fixture credential")?,
        }
        credentials
            .persist_noclobber(directory.join("encoded-api-key"))
            .map_err(|error| error.error)?;
        Ok(())
    })
    .await
    .assured("the temporary resource contains its CA and the planned key file");
}

#[when("valid and invalid Elasticsearch writer replacements are prepared")]
async fn when_elasticsearch_replacements_are_prepared(world: &mut ScenarioWorld) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned an index");
    let replacement = index
        .scope
        .scope()
        .create_writer_api_key(&[&index.index])
        .await
        .assured("the replacement keeps exactly the original writer privileges");
    let authority = index.proxy.authority().to_vec();
    let valid = root.join("elasticsearch-valid-replacement");
    let invalid = root.join("elasticsearch-invalid-replacement");
    write_identity(valid.clone(), authority.clone(), Some(replacement)).await;
    write_identity(invalid.clone(), authority, None).await;
    world.placeholders.insert(
        "es_valid_replacement".to_owned(),
        valid.display().to_string(),
    );
    world.placeholders.insert(
        "es_invalid_replacement".to_owned(),
        invalid.display().to_string(),
    );
}

#[when("the original Elasticsearch writer key is revoked")]
async fn when_original_elasticsearch_key_is_revoked(world: &mut ScenarioWorld) {
    let index = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned an index");
    let key_id = index.original_writer.id();
    let reply: Value = index
        .fixture
        .admin_client()
        .assured("the operator can revoke an owned key")
        .request(Method::DELETE, &["_security", "api_key"])
        .json(&json!({"ids":[key_id]}))
        .send()
        .await
        .assured("the operator reaches the fixture")
        .error_for_status()
        .assured("the fixture grants administrative revocation")
        .json()
        .await
        .assured("revocation identifies the keys it removed");
    assert_eq!(reply["invalidated_api_keys"], json!([key_id]));
}

#[when("Elasticsearch's next bulk answer keeps only its first item")]
async fn when_elasticsearch_bulk_reply_is_shortened(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario opened a controlled Elasticsearch proxy")
        .proxy
        .shorten_next_bulk_reply(1)
        .await;
}

#[when("Elasticsearch accepts its next bulk request and stalls its reply")]
async fn when_elasticsearch_stalls_its_reply(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario opened a controlled Elasticsearch proxy")
        .proxy
        .script_next_bulk(ProxyAction::Delay {
            stage: DelayStage::AfterForward,
            timing: ReplyTime::Stalled,
            received: None,
        })
        .await;
}

#[when("Elasticsearch refuses its next bulk request before processing any documents")]
async fn when_elasticsearch_refuses_before_processing(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario opened a controlled Elasticsearch proxy")
        .proxy
        .script_next_bulk(ProxyAction::ServiceError {
            status: StatusCode::TOO_MANY_REQUESTS,
            body: json!({"status": 429, "error": {"type": "es_rejected_execution_exception"}}),
            received: None,
        })
        .await;
}

#[then("the Elasticsearch index contains exactly these documents")]
async fn then_elasticsearch_documents(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected: Vec<Value> = serde_json::from_str(docstring(step))
        .assured("expected Elasticsearch documents are an array of objects");
    let fixture = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned its Elasticsearch index");
    fixture
        .scope
        .scope()
        .refresh(&fixture.index)
        .await
        .assured("the test can refresh its index");
    let response: Value = fixture
        .reader
        .request(Method::POST, &[&fixture.index, "_search"])
        .json(&json!({"size": 32, "track_total_hits": true, "sort": ["reading"]}))
        .send()
        .await
        .assured("the independent reader reaches the real Elasticsearch service")
        .error_for_status()
        .assured("the scope grants search on the provisioned index")
        .json()
        .await
        .assured("the fixture returns an Elasticsearch search reply");
    let hits = response["hits"]["hits"]
        .as_array()
        .assured("the search returns document hits");
    let documents: Vec<_> = hits.iter().map(|hit| &hit["_source"]).collect();
    assert_eq!(response["hits"]["total"]["value"], json!(expected.len()));
    assert_eq!(documents, expected.iter().collect::<Vec<_>>());
}

#[then("Elasticsearch received exactly these create attempts by document ID")]
async fn then_elasticsearch_create_attempts(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected: BTreeMap<String, usize> = serde_json::from_str(docstring(step))
        .assured("the expected attempts map document IDs to counts");
    let fixture = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario opened an Elasticsearch request observer");
    let requests = fixture.proxy.observed_requests().await;
    let mut counts = BTreeMap::new();
    for request in requests {
        if request.method != Method::POST.as_str()
            || !request
                .path_and_query
                .split('?')
                .next()
                .is_some_and(|path| path == format!("/{}/_bulk", fixture.index))
        {
            continue;
        }
        assert_eq!(request.authorization_scheme.as_deref(), Some("ApiKey"));
        assert_eq!(
            request.content_type.as_deref(),
            Some("application/x-ndjson")
        );
        assert!(request.body.ends_with(b"\n"));
        let body = std::str::from_utf8(&request.body).assured("bulk input is UTF-8 JSON lines");
        let lines: Vec<_> = body.lines().collect();
        let (pairs, remainder) = lines.as_chunks::<2>();
        assert!(remainder.is_empty(), "each create action has one document");
        for [action, document] in pairs {
            let action: Value = serde_json::from_str(action).assured("a bulk action is JSON");
            let document: Value = serde_json::from_str(document).assured("a bulk document is JSON");
            assert_eq!(action.as_object().map(serde_json::Map::len), Some(1));
            assert!(document.get("_id").is_none());
            let id = action["create"]["_id"]
                .as_str()
                .assured("the only action is a create with the expressed ID");
            *counts.entry(id.to_owned()).or_insert(0) += 1;
        }
    }
    assert_eq!(counts, expected);
}
