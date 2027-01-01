//! Public writer scenarios with an independent, scoped Elasticsearch reader.
//!
//! Layer: test harness.
//! - **Owns.** The provisioned Elasticsearch target, writer resource, controlled HTTPS replies
//!   and readback.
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
    time::Duration,
};

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{sync::oneshot, time::timeout};
use nervix_test_environment::elasticsearch::{
    ApiKey, Fixture, OpenScope, RestClient, ScopedUser, SecretValue,
    peer::{DelayStage, FaultProxy, ProxyAction, ReplyTime},
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use crate::{ScenarioWorld, docstring, initialize_scenario_identity, scenario_fixture_root};

pub(super) struct ElasticsearchEmission {
    fixture: Fixture,
    scope: OpenScope,
    original_writer: ApiKey,
    target: String,
    proxy: FaultProxy,
    reader: RestClient,
    held_bulk: Option<HeldBulk>,
    waiting_bulk_release: Option<oneshot::Sender<()>>,
    writer_sign_in: Option<WriterSignIn>,
}

enum WriterSignIn {
    Password(ScopedUser),
    Bearer {
        writer: ScopedUser,
        previous_token: SecretValue,
    },
}

struct HeldBulk {
    received: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

enum TargetKind {
    Index,
    DataStream,
}

impl fmt::Debug for ElasticsearchEmission {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ElasticsearchEmission")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl ElasticsearchEmission {
    pub(super) async fn close(self) -> io::Result<()> {
        drop(self.held_bulk);
        drop(self.waiting_bulk_release);
        let proxy_outcome = self.proxy.close().await;
        let scope_outcome = self.scope.close().await;
        proxy_outcome.and(scope_outcome)
    }

    async fn hold_next_bulk(
        &mut self,
        action: impl FnOnce(oneshot::Sender<()>, oneshot::Receiver<()>) -> ProxyAction,
    ) {
        assert!(self.held_bulk.is_none(), "only one bulk is held at a time");
        let (received, reached) = oneshot::channel();
        let (release, released) = oneshot::channel();
        self.proxy
            .script_next_bulk(action(received, released))
            .await;
        self.held_bulk = Some(HeldBulk {
            received: reached,
            release,
        });
    }
}

#[given("an Elasticsearch index and its scoped writer resource are ready")]
async fn given_elasticsearch_index(world: &mut ScenarioWorld) {
    provision_elasticsearch_target(world, TargetKind::Index).await;
}

#[given("an Elasticsearch data stream and its scoped writer resource are ready")]
async fn given_elasticsearch_data_stream(world: &mut ScenarioWorld) {
    provision_elasticsearch_target(world, TargetKind::DataStream).await;
}

#[given("the Elasticsearch stream write index has an unassigned replica")]
async fn given_elasticsearch_write_index_has_an_unassigned_replica(world: &mut ScenarioWorld) {
    let fixture = world
        .elasticsearch_emission
        .as_ref()
        .assured("the test provisioned an Elasticsearch data stream");
    let scope = fixture.scope.scope();
    let description = scope
        .describe_data_stream(&fixture.target)
        .await
        .assured("the fixture reads the provisioned data stream");
    let index = description["data_streams"][0]["indices"]
        .as_array()
        .and_then(|indices| indices.last())
        .and_then(|index| index["index_name"].as_str())
        .assured("the fixture identifies the current write index");
    scope
        .set_index_replicas(index, 1)
        .await
        .assured("the one-node fixture leaves one replica unassigned");
}

async fn provision_elasticsearch_target(world: &mut ScenarioWorld, kind: TargetKind) {
    initialize_scenario_identity(world);
    let (fixture, proxy) = world
        .dependencies
        .elasticsearch_fixture(&world.test_id)
        .await
        .assured("the pinned, secured Elasticsearch dependency and its HTTPS proxy start");
    let authority = proxy.authority().to_vec();
    let scope = fixture.open_scope();
    let properties = json!({"device": {"type": "keyword"}, "reading": {"type": "long"}});
    let target = match kind {
        TargetKind::Index => {
            let index = scope.scope().index_name("readings");
            scope
                .scope()
                .create_index(&index, json!({"number_of_replicas": 1}), properties)
                .await
                .assured("the operator provisions the index before the graph starts");
            world
                .placeholders
                .insert("es_index".to_owned(), index.clone());
            index
        }
        TargetKind::DataStream => {
            let stream = scope.scope().data_stream_name("readings");
            let template = scope.scope().template_name("readings");
            scope
                .scope()
                .create_data_stream(&stream, &template, properties)
                .await
                .assured("the operator provisions a standard stream before the graph starts");
            world
                .placeholders
                .insert("es_stream".to_owned(), stream.clone());
            stream
        }
    };
    let writer = scope
        .scope()
        .create_writer_api_key(&[&target])
        .await
        .assured("the fixture grants the writer only its index privileges");
    let reader_key = scope
        .scope()
        .create_reader_api_key(&[&target])
        .await
        .assured("the fixture grants an independent reader only its index privileges");
    let reader = fixture
        .client_with_api_key(&reader_key)
        .assured("the reader connects to the real fixture with verified HTTPS");
    let directory = scenario_fixture_root(world)
        .await
        .join("elasticsearch-identity");
    let key = writer.clone();
    write_identity(
        directory.clone(),
        authority,
        "encoded-api-key",
        move |file| key.write_encoded(file),
    )
    .await;
    world
        .placeholders
        .insert("es_identity".to_owned(), directory.display().to_string());
    world
        .placeholders
        .insert("es_origin".to_owned(), proxy.origin().to_string());
    world.elasticsearch_emission = Some(ElasticsearchEmission {
        fixture,
        scope,
        original_writer: writer,
        target,
        proxy,
        reader,
        held_bulk: None,
        waiting_bulk_release: None,
        writer_sign_in: None,
    });
}

#[given("an Elasticsearch read-only resource is prepared")]
async fn given_elasticsearch_read_only_resource(world: &mut ScenarioWorld) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned an Elasticsearch target");
    let read_only = index
        .scope
        .scope()
        .create_reader_api_key(&[&index.target])
        .await
        .assured("the fixture grants a read-only key that can read index metadata");
    let authority = index.proxy.authority().to_vec();
    let directory = root.join("elasticsearch-readonly-identity");
    write_identity(
        directory.clone(),
        authority,
        "encoded-api-key",
        move |file| read_only.write_encoded(file),
    )
    .await;
    world.placeholders.insert(
        "es_readonly_identity".to_owned(),
        directory.display().to_string(),
    );
}

async fn write_identity(
    directory: PathBuf,
    authority: Vec<u8>,
    file_name: &'static str,
    write: impl FnOnce(&mut std::fs::File) -> io::Result<()> + Send + 'static,
) {
    crate::common::runner_offload::off_the_runner(move || -> io::Result<()> {
        std::fs::create_dir(&directory)?;
        std::fs::write(directory.join("ca.pem"), authority)?;
        let mut credentials = tempfile::NamedTempFile::new_in(&directory)?;
        write(credentials.as_file_mut())?;
        credentials
            .persist_noclobber(directory.join(file_name))
            .map_err(|error| error.error)?;
        Ok(())
    })
    .await
    .assured("the temporary resource contains its CA and the planned credential file");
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
        .create_writer_api_key(&[&index.target])
        .await
        .assured("the replacement keeps exactly the original writer privileges");
    let authority = index.proxy.authority().to_vec();
    let valid = root.join("elasticsearch-valid-replacement");
    let invalid = root.join("elasticsearch-invalid-replacement");
    write_identity(
        valid.clone(),
        authority.clone(),
        "encoded-api-key",
        move |file| replacement.write_encoded(file),
    )
    .await;
    write_identity(invalid.clone(), authority, "encoded-api-key", |file| {
        file.write_all(b"invalid fixture credential")
    })
    .await;
    world.placeholders.insert(
        "es_valid_replacement".to_owned(),
        valid.display().to_string(),
    );
    world.placeholders.insert(
        "es_invalid_replacement".to_owned(),
        invalid.display().to_string(),
    );
}

#[when("another valid Elasticsearch writer replacement is prepared")]
async fn when_second_elasticsearch_replacement_is_prepared(world: &mut ScenarioWorld) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned an index");
    let replacement = index
        .scope
        .scope()
        .create_writer_api_key(&[&index.target])
        .await
        .assured("the second replacement keeps exactly the original writer privileges");
    let authority = index.proxy.authority().to_vec();
    let valid = root.join("elasticsearch-second-valid-replacement");
    write_identity(valid.clone(), authority, "encoded-api-key", move |file| {
        replacement.write_encoded(file)
    })
    .await;
    world.placeholders.insert(
        "es_second_valid_replacement".to_owned(),
        valid.display().to_string(),
    );
}

#[given(expr = "an Elasticsearch writer has mounted {word} credentials")]
async fn given_elasticsearch_writer_credentials(world: &mut ScenarioWorld, sign_in: String) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_mut()
        .assured("the scenario provisioned an index");
    let scope = index.scope.scope();
    let writer = scope
        .create_writer_user(&[&index.target])
        .await
        .assured("the writer has only its index privileges");
    let (settings, material, writer_sign_in) = match sign_in.as_str() {
        "password" => (
            format!(
                "username = '{}', password_file = '{{{{ es_identity }}}}/credential'",
                writer.username()
            ),
            writer.password().clone(),
            WriterSignIn::Password(writer),
        ),
        "bearer" => {
            let token = scope
                .issue_bearer_token(&writer)
                .await
                .assured("an external issuer gives the writer a token");
            (
                "bearer_token_file = '{{ es_identity }}/credential'".to_owned(),
                token.clone(),
                WriterSignIn::Bearer {
                    writer,
                    previous_token: token,
                },
            )
        }
        _ => panic!("the scenario must choose password or bearer credentials"),
    };
    let authority = index.proxy.authority().to_vec();
    let original = root.join("elasticsearch-original-credential");
    let invalid = root.join("elasticsearch-invalid-credential");
    write_identity(
        original.clone(),
        authority.clone(),
        "credential",
        move |file| material.write_to(file),
    )
    .await;
    write_identity(invalid.clone(), authority, "credential", |file| {
        file.write_all(b"bad\nsecond line\n")
    })
    .await;
    world
        .placeholders
        .insert("es_writer_settings".to_owned(), settings);
    world.placeholders.insert(
        "es_original_credential".to_owned(),
        original.display().to_string(),
    );
    world.placeholders.insert(
        "es_invalid_credential".to_owned(),
        invalid.display().to_string(),
    );
    index.writer_sign_in = Some(writer_sign_in);
}

#[given("the Elasticsearch client starts with read-only bearer credentials")]
async fn given_elasticsearch_reader_credential(world: &mut ScenarioWorld) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_mut()
        .assured("the scenario provisioned an index");
    let scope = index.scope.scope();
    let original = root.join("elasticsearch-original-credential");
    let authority = index.proxy.authority().to_vec();
    let reader = scope
        .create_reader_user(&[&index.target])
        .await
        .assured("the restricted user can read and inspect the target");
    let writer = scope
        .create_writer_user(&[&index.target])
        .await
        .assured("the writer can create documents");
    let previous_token = scope
        .issue_bearer_token(&reader)
        .await
        .assured("an external issuer gives the reader a token");
    let credential = previous_token.clone();
    write_identity(original.clone(), authority, "credential", move |file| {
        credential.write_to(file)
    })
    .await;
    index.writer_sign_in = Some(WriterSignIn::Bearer {
        writer,
        previous_token,
    });
    world.placeholders.insert(
        "es_writer_settings".to_owned(),
        "bearer_token_file = '{{ es_identity }}/credential'".to_owned(),
    );
    world.placeholders.insert(
        "es_original_credential".to_owned(),
        original.display().to_string(),
    );
}

#[when("a new Elasticsearch writer credential is prepared")]
async fn when_new_elasticsearch_credential(world: &mut ScenarioWorld) {
    let root = scenario_fixture_root(world).await;
    let index = world
        .elasticsearch_emission
        .as_mut()
        .assured("the scenario provisioned an index");
    let scope = index.scope.scope();
    let replacement = root.join("elasticsearch-replacement-credential");
    let authority = index.proxy.authority().to_vec();
    match index
        .writer_sign_in
        .as_mut()
        .assured("the writer has a credential")
    {
        WriterSignIn::Password(user) => {
            scope
                .rotate_password(user)
                .await
                .assured("the operator changes the user's password");
            let password = user.password().clone();
            write_identity(replacement.clone(), authority, "credential", move |file| {
                password.write_to(file)
            })
            .await;
        }
        WriterSignIn::Bearer { writer, .. } => {
            let token = scope
                .issue_bearer_token(writer)
                .await
                .assured("an external issuer makes the new writer token");
            write_identity(replacement.clone(), authority, "credential", move |file| {
                token.write_to(file)
            })
            .await;
        }
    }
    world.placeholders.insert(
        "es_new_credential".to_owned(),
        replacement.display().to_string(),
    );
}

#[when("the previous Elasticsearch token is revoked if used")]
async fn when_previous_elasticsearch_token_revoked(world: &mut ScenarioWorld) {
    let index = world
        .elasticsearch_emission
        .as_ref()
        .assured("the scenario provisioned an index");
    if let Some(WriterSignIn::Bearer { previous_token, .. }) = &index.writer_sign_in {
        index
            .scope
            .scope()
            .invalidate_bearer_token(previous_token)
            .await
            .assured("the former bearer token is revoked");
    }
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

#[when("the next Elasticsearch bulk request waits before forwarding")]
async fn when_elasticsearch_bulk_waits_before_forwarding(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch data stream")
        .hold_next_bulk(|received, release| ProxyAction::Delay {
            stage: DelayStage::BeforeForward,
            timing: ReplyTime::OnRelease(release),
            received: Some(received),
        })
        .await;
}

#[when("the next Elasticsearch bulk reply waits after forwarding")]
async fn when_elasticsearch_bulk_reply_waits_after_forwarding(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch data stream")
        .hold_next_bulk(|received, release| ProxyAction::Delay {
            stage: DelayStage::AfterForward,
            timing: ReplyTime::OnRelease(release),
            received: Some(received),
        })
        .await;
}

#[when("the next Elasticsearch bulk reply will be lost after Elasticsearch accepts the write")]
async fn when_elasticsearch_bulk_reply_is_lost_after_acceptance(world: &mut ScenarioWorld) {
    world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch data stream")
        .hold_next_bulk(|accepted, release| ProxyAction::DropAfterAcceptance {
            accepted,
            release_drop: Some(release),
        })
        .await;
}

#[when("the Elasticsearch data stream rolls over while that bulk is waiting")]
async fn when_elasticsearch_rolls_over_during_bulk(world: &mut ScenarioWorld) {
    let fixture = world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch data stream");
    let held = fixture.held_bulk.take().assured("one bulk is waiting");
    timeout(Duration::from_secs(30), held.received)
        .await
        .assured("the controlled proxy reached the chosen point in the bulk exchange")
        .assured("the proxy notified the test before releasing the bulk");
    let rollover = fixture
        .scope
        .scope()
        .rollover_data_stream(&fixture.target)
        .await
        .assured("the fixture administrator can roll over the stream");
    assert_eq!(rollover["rolled_over"], Value::Bool(true));
    assert_ne!(rollover["old_index"], rollover["new_index"]);
    held.release
        .send(())
        .assured("the bulk exchange is still waiting for rollover");
}

#[then(expr = "within {string} the held Elasticsearch bulk exchange is waiting")]
async fn then_held_elasticsearch_bulk_is_waiting(world: &mut ScenarioWorld, within: String) {
    let within = nervix_models::parse_duration_text(&within)
        .assured("the scenario wait duration is a valid duration expression");
    let fixture = world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch target");
    let held = fixture.held_bulk.take().assured("one bulk is held");
    timeout(within, held.received)
        .await
        .assured("the controlled proxy reached the held point in the bulk exchange")
        .assured("the proxy notified the test while holding the bulk exchange");
    fixture.waiting_bulk_release = Some(held.release);
}

#[when("the held Elasticsearch bulk exchange is released")]
async fn when_held_elasticsearch_bulk_is_released(world: &mut ScenarioWorld) {
    let fixture = world
        .elasticsearch_emission
        .as_mut()
        .assured("the test provisioned an Elasticsearch target");
    let release = fixture
        .waiting_bulk_release
        .take()
        .assured("one bulk exchange is currently held and waiting for release");
    world.background_plexus_unblocked_at = Some(nervix_primitives::time::Instant::now());
    release
        .send(())
        .assured("the controlled proxy is still waiting to release the bulk exchange");
}

#[then(regex = r"^the Elasticsearch (?:index|data stream) contains exactly these documents$")]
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
        .refresh(&fixture.target)
        .await
        .assured("the test can refresh its index");
    let response: Value = fixture
        .reader
        .request(Method::POST, &[&fixture.target, "_search"])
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
    expect_create_attempts(world, step, "ApiKey").await;
}

#[then(expr = "Elasticsearch received exactly these create attempts by document ID using {word}")]
async fn then_elasticsearch_create_attempts_using(
    world: &mut ScenarioWorld,
    scheme: String,
    #[step] step: &Step,
) {
    expect_create_attempts(world, step, &scheme).await;
}

async fn expect_create_attempts(world: &mut ScenarioWorld, step: &Step, scheme: &str) {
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
                .is_some_and(|path| path == format!("/{}/_bulk", fixture.target))
        {
            continue;
        }
        assert_eq!(request.authorization_scheme.as_deref(), Some(scheme));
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
