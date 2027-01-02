//! Public observations of endpoint request completion.
//!
//! Layer: test harness.
//! - **Owns.** Named HTTP requests, their response observations and a causal response boundary.
//! - **Depends on.** Public HTTP listeners, the client outcome vocabulary and scenario fixtures.
//! - **Must not know.** Intake windows, ACK roots or runtime routing internals.

use std::{collections::BTreeMap, time::Duration};

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    task::{AbortOnDropHandle, spawn},
    time::{Instant, timeout},
};

use crate::{ScenarioWorld, docstring, expand_placeholders};

const RESPONSE_OBSERVATION: Duration = Duration::from_secs(60);

struct EndpointHttpResponse {
    status: u16,
    body: Vec<u8>,
    retry_after: Option<String>,
    received_at: Instant,
}

enum RequestState {
    Pending(AbortOnDropHandle<EndpointHttpResponse>),
    Complete(EndpointHttpResponse),
}

#[derive(Default)]
pub(crate) struct EndpointRequests {
    requests: BTreeMap<String, RequestState>,
    boundary: Option<Instant>,
}

impl EndpointRequests {
    fn post(&mut self, name: String, uri: String, host: String, payload: String) {
        let task = spawn(async move {
            let client = reqwest::Client::builder()
                .timeout(RESPONSE_OBSERVATION)
                .build()
                .unwrap_or_else(|error| panic!("failed to build endpoint observer: {error}"));
            let response = client
                .post(uri)
                .header(reqwest::header::HOST, host)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(payload)
                .send()
                .await
                .unwrap_or_else(|error| {
                    // reqwest's own text names only the request; the transport's cause lies
                    // beneath.
                    let error = error_stack::Report::new(error);
                    panic!("endpoint request failed: {error:#}")
                });
            let received_at = Instant::now();
            let status = response.status().as_u16();
            let retry_after = match response.headers().get(reqwest::header::RETRY_AFTER) {
                Some(value) => {
                    let value = value
                        .to_str()
                        .unwrap_or_else(|error| panic!("invalid Retry-After: {error}"));
                    Some(value.to_owned())
                }
                None => None,
            };
            let body = response
                .bytes()
                .await
                .unwrap_or_else(|error| panic!("endpoint response body failed: {error}"))
                .to_vec();
            EndpointHttpResponse {
                status,
                body,
                retry_after,
                received_at,
            }
        });
        assert!(
            self.requests
                .insert(name, RequestState::Pending(AbortOnDropHandle::new(task)))
                .is_none(),
            "each endpoint request has its own scenario name"
        );
    }

    async fn collect(&mut self, name: &str) -> &EndpointHttpResponse {
        let state = self
            .requests
            .remove(name)
            .unwrap_or_else(|| panic!("endpoint request '{name}' was not started"));
        let response = match state {
            RequestState::Pending(task) => {
                let result = timeout(RESPONSE_OBSERVATION, task)
                    .await
                    .unwrap_or_else(|error| {
                        panic!("endpoint request '{name}' did not answer: {error}")
                    });
                result.unwrap_or_else(|error| panic!("endpoint observer '{name}' failed: {error}"))
            }
            RequestState::Complete(response) => response,
        };
        self.requests
            .insert(name.to_owned(), RequestState::Complete(response));
        let Some(RequestState::Complete(response)) = self.requests.get(name) else {
            panic!("the response was inserted immediately above");
        };
        response
    }
}

#[when(expr = "endpoint request {string} is posted on node {string} host {string} path {string}")]
async fn post(
    world: &mut ScenarioWorld,
    name: String,
    node: String,
    host: String,
    path: String,
    #[step] step: &cucumber::gherkin::Step,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payload = expand_placeholders(world, docstring(step));
    let uri = world
        .cluster()
        .http_uri(&node, &path)
        .unwrap_or_else(|error| panic!("endpoint node '{node}' is unavailable: {error}"));
    world.endpoint_requests.post(name, uri, host, payload);
}

/// Send enough independent records in one acknowledged request to fill a Core NATS client's
/// socket while the controlled endpoint stops reading it. A small single-record write can finish
/// its local flush before the endpoint drops the connection.
#[when(
    expr = "endpoint request {string} posts {int} padded records of branch {string} on node \
            {string} host {string} path {string}"
)]
async fn post_padded_records(
    world: &mut ScenarioWorld,
    name: String,
    count: usize,
    branch: String,
    node: String,
    host: String,
    path: String,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let uri = world
        .cluster()
        .http_uri(&node, &path)
        .unwrap_or_else(|error| panic!("endpoint node '{node}' is unavailable: {error}"));
    let padding = "x".repeat(240_000);
    let records = (1..=count)
        .map(|number| {
            serde_json::json!({
                "branch": &branch,
                "record": format!("{branch}-burst-{number}"),
                "padding": &padding,
            })
        })
        .collect::<Vec<_>>();
    let payload = serde_json::to_string(&records)
        .assured("the scenario's strings and integer record numbers form valid JSON");
    world.endpoint_requests.post(name, uri, host, payload);
    world
        .placeholders
        .insert("nats_burst_count".to_string(), count.to_string());
    world
        .placeholders
        .insert("nats_padding_bytes".to_string(), padding.len().to_string());
}

/// The request is still held: the node has not answered it within `duration`, which leaves the
/// request outstanding for a later observation.
#[then(expr = "endpoint request {string} has not answered within {string}")]
async fn has_not_answered_within(world: &mut ScenarioWorld, name: String, duration: String) {
    let duration = nervix_models::parse_duration_text(&duration)
        .expect("step duration must be a valid duration");
    nervix_primitives::time::sleep(duration).await;
    match world.endpoint_requests.requests.get(&name) {
        Some(RequestState::Pending(task)) => assert!(
            !task.is_finished(),
            "endpoint request '{name}' answered within {duration:?} while the node held it"
        ),
        Some(RequestState::Complete(_)) => {
            panic!("endpoint request '{name}' was already observed answered")
        }
        None => panic!("endpoint request '{name}' was not started"),
    }
}

#[when(expr = "endpoint request {string} disconnects")]
#[then(expr = "endpoint request {string} disconnects")]
async fn disconnect(world: &mut ScenarioWorld, name: String) {
    let request = world
        .endpoint_requests
        .requests
        .remove(&name)
        .assured("the scenario posted this endpoint request");
    assert!(matches!(request, RequestState::Pending(_)));
    drop(request);
}

#[when("the endpoint response boundary is recorded")]
async fn record_boundary(world: &mut ScenarioWorld) {
    world.endpoint_requests.boundary = Some(Instant::now());
}

#[then(expr = "endpoint request {string} answers HTTP {int} with {string} cause {string}")]
async fn answers(
    world: &mut ScenarioWorld,
    name: String,
    status: u16,
    class: String,
    cause: String,
) {
    let response = world.endpoint_requests.collect(&name).await;
    assert_eq!(
        response.status,
        status,
        "endpoint request '{name}' answered with {:?}",
        String::from_utf8_lossy(&response.body)
    );
    let outcome: serde_json::Value =
        serde_json::from_slice(&response.body).unwrap_or_else(|error| {
            panic!("endpoint did not encode the client outcome vocabulary: {error}")
        });
    assert_eq!(
        outcome,
        serde_json::json!({ "outcome": class, "cause": cause })
    );
}

#[then(expr = "endpoint request {string} answers HTTP {int}")]
async fn answers_status(world: &mut ScenarioWorld, name: String, status: u16) {
    let response = world.endpoint_requests.collect(&name).await;
    assert_eq!(response.status, status, "endpoint request '{name}'");
}

#[then(expr = "endpoint request {string} answers after the recorded response boundary")]
async fn after_boundary(world: &mut ScenarioWorld, name: String) {
    let boundary = world
        .endpoint_requests
        .boundary
        .assured("the scenario recorded its response boundary");
    let response = world.endpoint_requests.collect(&name).await;
    assert!(
        response.received_at >= boundary,
        "the endpoint answered before downstream acknowledgement was released"
    );
}

#[then(expr = "endpoint request {string} answers before the recorded response boundary")]
async fn before_boundary(world: &mut ScenarioWorld, name: String) {
    let boundary = world
        .endpoint_requests
        .boundary
        .assured("the scenario recorded its response boundary");
    let response = world.endpoint_requests.collect(&name).await;
    assert!(
        response.received_at <= boundary,
        "the endpoint answer was still waiting"
    );
}

#[then(expr = "endpoint request {string} asks to retry after {string}")]
async fn retry_after(world: &mut ScenarioWorld, name: String, expected: String) {
    let response = world.endpoint_requests.collect(&name).await;
    assert_eq!(response.retry_after.as_deref(), Some(expected.as_str()));
}

#[then(expr = "endpoint request {string} supplies no retry delay")]
async fn no_retry_after(world: &mut ScenarioWorld, name: String) {
    let response = world.endpoint_requests.collect(&name).await;
    assert_eq!(response.retry_after, None);
}

/// Posts sequential JSON records `{"tenant": branch, "seq": n}` on `path` until one request does
/// not answer within `hold_duration`, proving backpressure held the sender back. Keeps the held
/// request under `name` and records its sequence number in `world.placeholders["{name}_seq"]`.
#[when(
    expr = "endpoint requests of branch {string} from seq {int} up to {int} are posted on node \
            {string} host {string} path {string} until request {string} is held back for {string}"
)]
#[allow(clippy::too_many_arguments)]
async fn post_branch_until_held_back(
    world: &mut ScenarioWorld,
    branch: String,
    start_seq: i64,
    max_seq: i64,
    node: String,
    host: String,
    path: String,
    name: String,
    hold_duration: String,
) {
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let hold_duration = nervix_models::parse_duration_text(&hold_duration)
        .expect("step duration must be a valid duration");
    let uri = world
        .cluster()
        .http_uri(&node, &path)
        .unwrap_or_else(|error| panic!("endpoint node '{node}' is unavailable: {error}"));
    for seq in start_seq..=max_seq {
        let payload = serde_json::json!({
            "tenant": &branch,
            "seq": seq,
        })
        .to_string();
        let req_name = format!("{name}_probe_{seq}");
        world
            .endpoint_requests
            .post(req_name.clone(), uri.clone(), host.clone(), payload);
        let Some(RequestState::Pending(mut task)) =
            world.endpoint_requests.requests.remove(&req_name)
        else {
            panic!("the probe request was just inserted as pending");
        };
        match timeout(hold_duration, &mut task).await {
            Ok(Ok(response)) => {
                assert_eq!(
                    response.status,
                    202,
                    "probe request {seq} for branch '{branch}' answered unexpectedly with {:?}",
                    String::from_utf8_lossy(&response.body)
                );
            }
            Ok(Err(error)) => panic!("endpoint probe {seq} failed: {error}"),
            Err(_) => {
                assert!(
                    world
                        .endpoint_requests
                        .requests
                        .insert(name.clone(), RequestState::Pending(task))
                        .is_none(),
                    "each endpoint request has its own scenario name"
                );
                world
                    .placeholders
                    .insert(format!("{name}_seq"), seq.to_string());
                return;
            }
        }
    }
    panic!(
        "all endpoint requests {start_seq}..={max_seq} for branch '{branch}' answered HTTP 202 \
         within {hold_duration:?} without backpressure"
    );
}

#[then(
    expr = "within {string} the relay subscription receives branch {string} records from seq \
            {int} through {string} with tier {string} in order"
)]
async fn subscription_receives_branch_seqs_in_order(
    world: &mut ScenarioWorld,
    duration: String,
    branch: String,
    start_seq: i64,
    end_seq_placeholder: String,
    tier: String,
) {
    let duration = nervix_models::parse_duration_text(&duration)
        .expect("step duration must be a valid duration");
    let end_seq: i64 = expand_placeholders(world, &end_seq_placeholder)
        .parse()
        .unwrap_or_else(|error| {
            panic!("invalid end seq placeholder '{end_seq_placeholder}': {error}")
        });
    assert!(
        end_seq >= start_seq,
        "end seq {end_seq} must be at least start seq {start_seq}"
    );
    let session = world
        .active_session
        .as_mut()
        .expect("an active session with subscription must exist");
    let deadline = Instant::now() + duration;
    let mut observed = Vec::new();
    for seq in start_seq..=end_seq {
        let now = Instant::now();
        assert!(
            now < deadline,
            "timed out waiting for branch '{branch}' seq {seq}; observed {observed:?}"
        );
        let wait = deadline.saturating_duration_since(now);
        let event = session
            .try_next_subscription(wait)
            .await
            .expect("failed while waiting for subscription payloads")
            .unwrap_or_else(|| {
                panic!("timed out waiting for branch '{branch}' seq {seq}; observed {observed:?}")
            });
        let payload = event.payload;
        observed.push(payload.clone());
        world.last_subscription_payload = Some(payload.clone());
        let expected_tenant = format!(r#""tenant":"{branch}""#);
        let expected_seq = format!(r#""seq":{seq}"#);
        let expected_tier = format!(r#""tier":"{tier}""#);
        assert!(
            payload.contains(&expected_tenant)
                && payload.contains(&expected_seq)
                && payload.contains(&expected_tier),
            "expected next payload for branch '{branch}' seq {seq} tier '{tier}', got \
             {payload:?}; observed {observed:?}"
        );
    }
}
