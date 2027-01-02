//! Outside the layer order: public Cucumber steps for the BigQuery connector.
//!
//! - **Owns.** BigQuery fixture startup, per-scenario dataset and table provisioning,
//!   mounted token/trust resource directories, independent GoogleSQL readback, and scripted
//!   BigQuery REST/gRPC peers for lost-reply, `row_errors`, availability, timeout, and rotation
//!   scenarios.
//! - **Depends on.** The BigQuery test-environment fixture, reqwest, tonic, and the scenario
//!   world.
//! - **Must not know.** Connector internals, protobuf encoding, batching, or retry logic.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the BigQuery public scenario steps")
)]

pub(super) mod workload_identity;

use std::{collections::VecDeque, convert::Infallible, net::Ipv4Addr};

use futures_util::stream::try_unfold;
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse, RowError,
    append_rows_response::{AppendResult, Response as AppendResponse},
    row_error::RowErrorCode,
};
use http_body_util::Full;
use hyper::{
    Method, Request as HttpRequest, Response as HttpResponse, StatusCode,
    body::{Bytes, Incoming},
    header::{AUTHORIZATION, CONTENT_TYPE},
    service::service_fn,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
};
use nervix_primitives::{
    net::TcpListener,
    sync::{Arc, CancellationToken, DropGuard, Mutex, StdArc},
    task::{AbortOnDropHandle, JoinSet, spawn},
};
use nervix_test_environment::bigquery::{LOCATION, PROJECT, TOKEN};
use reqwest::Method as ReqwestMethod;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::{Value, json};
use tokio_rustls::TlsAcceptor;
use tonic::{
    Request as TonicRequest, Response as TonicResponse, Status as TonicStatus, Streaming,
    body::Body,
    server::{Grpc, StreamingService},
};
use tonic_prost::ProstCodec;

use super::*;

const APPEND_ROWS_PATH: &str = "/google.cloud.bigquery.storage.v1.BigQueryWrite/AppendRows";

#[derive(Clone)]
pub(super) struct ObservedBigQueryAppend {
    pub(super) write_stream: String,
    pub(super) rows: Vec<Vec<u8>>,
    pub(super) bearer_token: String,
}

pub(super) struct ActiveBigQueryPeer {
    pub(super) observed_appends: Arc<Mutex<Vec<ObservedBigQueryAppend>>>,
    pub(super) expected_token: Arc<Mutex<String>>,
    pub(super) ca_pem: Vec<u8>,
    _stop: DropGuard,
    _serve: AbortOnDropHandle<()>,
}

#[derive(Clone, Copy)]
enum ScriptedBigQueryAction {
    Confirm,
    DropAfterAccept,
    RejectRow1FieldsError,
    Unavailable,
    StallForever,
}

#[given("BigQuery is running")]
async fn given_bigquery_is_running(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    world
        .dependencies
        .start_bigquery(&world.test_id)
        .await
        .expect("BigQuery test container should start");
    refresh_dependency_configuration(world);
    world
        .placeholders
        .insert("bigquery_project".to_owned(), PROJECT.to_owned());
}

#[given(expr = "node {string} has BigQuery writer identity resource directory {string}")]
async fn given_node_has_bigquery_writer_identity_dir(
    world: &mut ScenarioWorld,
    node_id: String,
    placeholder: String,
) {
    let authority = world
        .dependencies
        .bigquery_authority()
        .await
        .expect("BigQuery fixture authority should be available");
    let resource_dir = fresh_resource_directory(world, &node_id, &placeholder);
    std::fs::write(resource_dir.join("access-token"), TOKEN)
        .expect("BigQuery synthetic access token should be written");
    std::fs::write(resource_dir.join("ca.pem"), authority)
        .expect("BigQuery fixture CA certificate should be written");
}

#[given(expr = "node {string} has BigQuery dummy resource directory {string}")]
async fn given_node_has_bigquery_dummy_resource_dir(
    world: &mut ScenarioWorld,
    node_id: String,
    placeholder: String,
) {
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])
        .expect("dummy self-signed cert should generate");
    let resource_dir = fresh_resource_directory(world, &node_id, &placeholder);
    std::fs::write(resource_dir.join("access-token"), TOKEN)
        .expect("dummy access token should be written");
    std::fs::write(resource_dir.join("ca.pem"), cert.cert.pem())
        .expect("dummy CA cert should be written");
    world
        .placeholders
        .insert("bigquery_project".to_owned(), PROJECT.to_owned());
}

#[given(
    expr = "node {string} has BigQuery resource directory {string} with token {string} for the \
            controlled peer"
)]
async fn given_node_has_bigquery_controlled_peer_resource_dir(
    world: &mut ScenarioWorld,
    node_id: String,
    placeholder: String,
    token: String,
) {
    let token = expand_placeholders(world, &token);
    let ca_pem = world
        .bigquery_peer
        .as_ref()
        .expect("controlled BigQuery peer must be running before creating rotated resource dir")
        .ca_pem
        .clone();
    let resource_dir = fresh_resource_directory(world, &node_id, &placeholder);
    std::fs::write(resource_dir.join("access-token"), token)
        .expect("rotated peer token should be written");
    std::fs::write(resource_dir.join("ca.pem"), ca_pem).expect("peer CA cert should be written");
}

#[when(expr = "the controlled BigQuery peer switches its required token to {string}")]
async fn when_controlled_bigquery_peer_switches_token(world: &mut ScenarioWorld, token: String) {
    let token = expand_placeholders(world, &token);
    let expected = world
        .bigquery_peer
        .as_ref()
        .expect("controlled BigQuery peer must be running")
        .expected_token
        .clone();
    *expected.lock().await = token;
}

async fn ensure_bigquery_dataset(world: &mut ScenarioWorld) -> String {
    if let Some(dataset) = &world.bigquery_dataset {
        return dataset.clone();
    }
    let dataset = format!("scope_{}", uuid::Uuid::now_v7().simple());
    let rest = world
        .dependencies
        .bigquery_rest()
        .await
        .expect("BigQuery REST client should be available");
    rest.request(ReqwestMethod::POST, &["datasets"])
        .json(&json!({
            "datasetReference": { "projectId": PROJECT, "datasetId": dataset },
            "location": LOCATION
        }))
        .send()
        .await
        .expect("BigQuery dataset creation request should complete")
        .error_for_status()
        .expect("BigQuery dataset creation should succeed");
    world.bigquery_dataset = Some(dataset.clone());
    world
        .placeholders
        .insert("bigquery_dataset".to_owned(), dataset.clone());
    dataset
}

#[given(expr = "BigQuery table {string} exists with schema")]
async fn given_bigquery_table_exists_with_schema(
    world: &mut ScenarioWorld,
    table: String,
    step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let dataset = ensure_bigquery_dataset(world).await;
    let schema_text = step
        .docstring
        .as_deref()
        .expect("BigQuery table schema step requires a JSON docstring");
    let fields: Value =
        serde_json::from_str(schema_text).expect("BigQuery table schema docstring must be JSON");
    let rest = world
        .dependencies
        .bigquery_rest()
        .await
        .expect("BigQuery REST client should be available");
    rest.request(ReqwestMethod::POST, &["datasets", &dataset, "tables"])
        .json(&json!({
            "tableReference": {
                "projectId": PROJECT,
                "datasetId": dataset,
                "tableId": table,
            },
            "schema": { "fields": fields },
        }))
        .send()
        .await
        .expect("BigQuery table creation request should complete")
        .error_for_status()
        .expect("BigQuery table creation should succeed");
    world
        .dependencies
        .bigquery_prepare_default_stream(&dataset, &table)
        .await
        .expect("BigQuery setup should initialize the pinned emulator's _default stream");
}

#[then(expr = "the BigQuery table {string} eventually holds exactly these rows of {string}")]
async fn then_bigquery_table_eventually_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let dataset = world
        .bigquery_dataset
        .clone()
        .expect("BigQuery dataset should be provisioned before reading rows");
    let mut expected: Vec<String> = step
        .docstring
        .as_deref()
        .expect("BigQuery expected rows step requires a docstring")
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    expected.sort();
    let rest = world
        .dependencies
        .bigquery_rest()
        .await
        .expect("BigQuery REST client should be available");
    let sql = format!("SELECT {columns} FROM `{PROJECT}.{dataset}.{table}`");
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        nervix_primitives::task::consume_budget().await;
        let reply: Value = rest
            .request(ReqwestMethod::POST, &["queries"])
            .json(&json!({
                "query": sql,
                "useLegacySql": false,
                "location": LOCATION,
            }))
            .send()
            .await
            .expect("BigQuery SQL readback request should complete")
            .error_for_status()
            .expect("BigQuery SQL readback should succeed")
            .json()
            .await
            .expect("BigQuery SQL readback body should be JSON");
        let mut rows = format_bigquery_rows(&reply);
        rows.sort();
        if rows == expected {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "BigQuery table `{PROJECT}.{dataset}.{table}` did not reach expected \
                 rows.\nExpected:\n{expected:#?}\nObserved:\n{rows:#?}"
            );
        }
        nervix_primitives::time::sleep(Duration::from_millis(150)).await;
    }
}

fn format_bigquery_cell(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "null".to_owned(),
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(items)) => {
            let inner = items
                .iter()
                .map(|item| format_bigquery_cell(item.get("v")))
                .collect::<Vec<_>>()
                .join(",");
            format!("[{inner}]")
        }
        Some(Value::Object(map)) => {
            if let Some(Value::Array(fields)) = map.get("f") {
                let inner = fields
                    .iter()
                    .map(|field| format_bigquery_cell(field.get("v")))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("{{{inner}}}")
            } else {
                Value::Object(map.clone()).to_string()
            }
        }
        Some(other) => other.to_string(),
    }
}

fn format_bigquery_rows(reply: &Value) -> Vec<String> {
    let Some(rows) = reply.get("rows").and_then(Value::as_array) else {
        return Vec::new();
    };
    rows.iter()
        .map(|row| {
            row.get("f")
                .and_then(Value::as_array)
                .map(|cells| {
                    cells
                        .iter()
                        .map(|cell| format_bigquery_cell(cell.get("v")))
                        .collect::<Vec<_>>()
                        .join(" | ")
                })
                .unwrap_or_default()
        })
        .collect()
}

struct ControlledPeerSpec {
    tables: Vec<String>,
    dataset: String,
    script: VecDeque<ScriptedBigQueryAction>,
    default_action: ScriptedBigQueryAction,
    initial_token: String,
    node_id: String,
    placeholder: String,
}

async fn start_controlled_bigquery_peer(world: &mut ScenarioWorld, spec: ControlledPeerSpec) {
    let ControlledPeerSpec {
        tables,
        dataset,
        script,
        default_action,
        initial_token,
        node_id,
        placeholder,
    } = spec;
    initialize_scenario_identity(world);
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])
        .expect("self-signed peer certificate should generate");
    let cert_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.key_pair.serialize_pem().into_bytes();

    let certificates = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .expect("generated PEM cert should parse");
    let key = PrivateKeyDer::from_pem_slice(&key_pem).expect("generated PEM key should parse");
    let mut tls_config =
        rustls::ServerConfig::builder_with_provider(nervix_crypto::tls::fips_provider())
            .with_safe_default_protocol_versions()
            .expect("TLS versions should configure")
            .with_no_client_auth()
            .with_single_cert(certificates, key)
            .expect("peer cert and key should configure");
    tls_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = TlsAcceptor::from(StdArc::new(tls_config));

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("controlled BigQuery peer should bind");
    let addr = listener
        .local_addr()
        .expect("controlled BigQuery peer should have local addr");
    let origin = format!("https://{addr}");

    let observed_appends: Arc<Mutex<Vec<ObservedBigQueryAppend>>> =
        Arc::new(Mutex::new(Vec::new()));
    let expected_token: Arc<Mutex<String>> = Arc::new(Mutex::new(initial_token.clone()));
    let replies: Arc<Mutex<VecDeque<ScriptedBigQueryAction>>> = Arc::new(Mutex::new(script));

    let table_responses: StdArc<Vec<(String, Vec<u8>)>> = StdArc::new(
        tables
            .into_iter()
            .map(|table| {
                let path =
                    format!("/bigquery/v2/projects/{PROJECT}/datasets/{dataset}/tables/{table}");
                let body = serde_json::to_vec(&json!({
                    "kind": "bigquery#table",
                    "type": "TABLE",
                    "tableReference": {
                        "projectId": PROJECT,
                        "datasetId": dataset,
                        "tableId": table,
                    },
                    "schema": {
                        "fields": [
                            {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
                            {"name": "temperature", "type": "FLOAT64", "mode": "REQUIRED"},
                        ]
                    }
                }))
                .expect("table metadata JSON should serialize");
                (path, body)
            })
            .collect(),
    );

    let end = CancellationToken::new();
    let stop = end.clone().drop_guard();
    let appends_ref = observed_appends.clone();
    let token_ref = expected_token.clone();
    let serve = spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let stream = nervix_primitives::select! {
                _ = end.cancelled() => break,
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => stream,
                    Err(_) => break,
                }
            };
            let acceptor = acceptor.clone();
            let table_responses = table_responses.clone();
            let appends = appends_ref.clone();
            let token_guard = token_ref.clone();
            let replies = replies.clone();
            connections.spawn(async move {
                let Ok(tls) = acceptor.accept(stream).await else {
                    return;
                };
                let service = service_fn(move |request: HttpRequest<Incoming>| {
                    let table_responses = table_responses.clone();
                    let appends = appends.clone();
                    let token_guard = token_guard.clone();
                    let replies = replies.clone();
                    async move {
                        let expected = token_guard.lock().await.clone();
                        let auth_header = request
                            .headers()
                            .get(AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_owned();
                        let bearer = auth_header
                            .strip_prefix("Bearer ")
                            .unwrap_or_default()
                            .to_owned();
                        let auth_ok = bearer == expected;

                        if request.uri().path() == APPEND_ROWS_PATH {
                            let mut grpc = Grpc::new(
                                ProstCodec::<AppendRowsResponse, AppendRowsRequest>::default(),
                            );
                            let response = grpc
                                .streaming(
                                    ScriptedAppendService {
                                        appends,
                                        replies,
                                        default_action,
                                        expected_token: token_guard,
                                        request_bearer: bearer,
                                    },
                                    request,
                                )
                                .await;
                            return Ok::<_, Infallible>(response);
                        }
                        if !auth_ok {
                            return Ok::<_, Infallible>(
                                HttpResponse::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .body(Body::new(Full::new(Bytes::from_static(
                                        b"{\"error\":{\"code\":401,\"errors\":[{\"reason\":\"authError\"}]}}",
                                    ))))
                                    .expect("401 response should build"),
                            );
                        }
                        if request.method() == Method::GET
                            && let Some((_, body)) = table_responses
                                .iter()
                                .find(|(path, _)| path == request.uri().path())
                        {
                            return Ok::<_, Infallible>(
                                HttpResponse::builder()
                                    .status(StatusCode::OK)
                                    .header(CONTENT_TYPE, "application/json")
                                    .body(Body::new(Full::new(Bytes::from(body.clone()))))
                                    .expect("table metadata response should build"),
                            );
                        }
                        Ok::<_, Infallible>(
                            HttpResponse::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Body::new(Full::new(Bytes::from_static(
                                    b"{\"error\":{\"code\":404,\"errors\":[{\"reason\":\"notFound\"}]}}",
                                ))))
                                .expect("404 response should build"),
                        )
                    }
                });
                let _ = Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });

    let resource_dir = fresh_resource_directory(world, &node_id, &placeholder);
    std::fs::write(resource_dir.join("access-token"), initial_token)
        .expect("peer token should be written");
    std::fs::write(resource_dir.join("ca.pem"), &cert_pem).expect("peer CA cert should be written");

    world
        .placeholders
        .insert("bigquery_project".to_owned(), PROJECT.to_owned());
    world
        .placeholders
        .insert("bigquery_dataset".to_owned(), dataset);
    world
        .placeholders
        .insert("bigquery_rest_addr".to_owned(), origin.clone());
    world
        .placeholders
        .insert("bigquery_write_addr".to_owned(), origin);
    world.bigquery_peer = Some(ActiveBigQueryPeer {
        observed_appends,
        expected_token,
        ca_pem: cert_pem,
        _stop: stop,
        _serve: AbortOnDropHandle::new(serve),
    });
}

#[given(
    expr = "a controlled BigQuery peer for table {string} on dataset {string} drops the reply of \
            the second append after acceptance and node {string} has resource directory {string}"
)]
async fn given_controlled_bigquery_lost_reply_peer(
    world: &mut ScenarioWorld,
    table: String,
    dataset: String,
    node_id: String,
    placeholder: String,
) {
    let table = expand_placeholders(world, &table);
    let dataset = expand_placeholders(world, &dataset);
    start_controlled_bigquery_peer(
        world,
        ControlledPeerSpec {
            tables: vec![table],
            dataset,
            script: VecDeque::from([
                ScriptedBigQueryAction::Confirm,
                ScriptedBigQueryAction::DropAfterAccept,
                ScriptedBigQueryAction::Confirm,
            ]),
            default_action: ScriptedBigQueryAction::Confirm,
            initial_token: TOKEN.to_owned(),
            node_id,
            placeholder,
        },
    )
    .await;
}

#[given(
    expr = "a controlled BigQuery peer for table {string} on dataset {string} rejects row 1 of \
            the first append with FIELDS_ERROR and node {string} has resource directory {string}"
)]
async fn given_controlled_bigquery_row_errors_peer(
    world: &mut ScenarioWorld,
    table: String,
    dataset: String,
    node_id: String,
    placeholder: String,
) {
    let table = expand_placeholders(world, &table);
    let dataset = expand_placeholders(world, &dataset);
    start_controlled_bigquery_peer(
        world,
        ControlledPeerSpec {
            tables: vec![table],
            dataset,
            script: VecDeque::from([
                ScriptedBigQueryAction::RejectRow1FieldsError,
                ScriptedBigQueryAction::Confirm,
            ]),
            default_action: ScriptedBigQueryAction::Confirm,
            initial_token: TOKEN.to_owned(),
            node_id,
            placeholder,
        },
    )
    .await;
}

#[given(
    expr = "a controlled BigQuery peer for table {string} on dataset {string} answers every \
            append with UNAVAILABLE and node {string} has resource directory {string}"
)]
async fn given_controlled_bigquery_unavailable_peer(
    world: &mut ScenarioWorld,
    table: String,
    dataset: String,
    node_id: String,
    placeholder: String,
) {
    let table = expand_placeholders(world, &table);
    let dataset = expand_placeholders(world, &dataset);
    start_controlled_bigquery_peer(
        world,
        ControlledPeerSpec {
            tables: vec![table],
            dataset,
            script: VecDeque::new(),
            default_action: ScriptedBigQueryAction::Unavailable,
            initial_token: TOKEN.to_owned(),
            node_id,
            placeholder,
        },
    )
    .await;
}

#[given(
    expr = "a controlled BigQuery peer for table {string} on dataset {string} stalls every append \
            forever and node {string} has resource directory {string}"
)]
async fn given_controlled_bigquery_stalled_append_peer(
    world: &mut ScenarioWorld,
    table: String,
    dataset: String,
    node_id: String,
    placeholder: String,
) {
    let table = expand_placeholders(world, &table);
    let dataset = expand_placeholders(world, &dataset);
    start_controlled_bigquery_peer(
        world,
        ControlledPeerSpec {
            tables: vec![table],
            dataset,
            script: VecDeque::new(),
            default_action: ScriptedBigQueryAction::StallForever,
            initial_token: TOKEN.to_owned(),
            node_id,
            placeholder,
        },
    )
    .await;
}

#[given(
    expr = "a controlled BigQuery peer for tables {string} on dataset {string} accepting token \
            {string} and node {string} has resource directory {string}"
)]
async fn given_controlled_bigquery_rotatable_peer(
    world: &mut ScenarioWorld,
    tables_csv: String,
    dataset: String,
    initial_token: String,
    node_id: String,
    placeholder: String,
) {
    let tables: Vec<String> = expand_placeholders(world, &tables_csv)
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    let dataset = expand_placeholders(world, &dataset);
    let initial_token = expand_placeholders(world, &initial_token);
    start_controlled_bigquery_peer(
        world,
        ControlledPeerSpec {
            tables,
            dataset,
            script: VecDeque::new(),
            default_action: ScriptedBigQueryAction::Confirm,
            initial_token,
            node_id,
            placeholder,
        },
    )
    .await;
}

struct ScriptedAppendService {
    appends: Arc<Mutex<Vec<ObservedBigQueryAppend>>>,
    replies: Arc<Mutex<VecDeque<ScriptedBigQueryAction>>>,
    default_action: ScriptedBigQueryAction,
    expected_token: Arc<Mutex<String>>,
    request_bearer: String,
}

impl StreamingService<AppendRowsRequest> for ScriptedAppendService {
    type Response = AppendRowsResponse;
    type ResponseStream =
        futures_util::stream::BoxStream<'static, Result<AppendRowsResponse, TonicStatus>>;
    type Future = futures_util::future::BoxFuture<
        'static,
        Result<TonicResponse<Self::ResponseStream>, TonicStatus>,
    >;

    fn call(&mut self, request: TonicRequest<Streaming<AppendRowsRequest>>) -> Self::Future {
        let appends = self.appends.clone();
        let replies = self.replies.clone();
        let default_action = self.default_action;
        let expected_token = self.expected_token.clone();
        let request_bearer = self.request_bearer.clone();
        Box::pin(async move {
            let expected = expected_token.lock().await.clone();
            if request_bearer != expected {
                return Err(TonicStatus::unauthenticated("expired or invalid token"));
            }
            let incoming = request.into_inner();
            let stream = try_unfold(
                (incoming, String::new()),
                move |(mut incoming, mut active_stream)| {
                    let appends = appends.clone();
                    let replies = replies.clone();
                    let expected_token = expected_token.clone();
                    let request_bearer = request_bearer.clone();
                    async move {
                        let Some(append) = incoming.message().await? else {
                            return Ok(None);
                        };
                        let expected = expected_token.lock().await.clone();
                        if request_bearer != expected {
                            return Err(TonicStatus::unauthenticated("token rotated mid-stream"));
                        }
                        if !append.write_stream.is_empty() {
                            active_stream = append.write_stream.clone();
                        }
                        let rows = match append.rows {
                        Some(
                            googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::append_rows_request::Rows::ProtoRows(data),
                        ) => data.rows.map(|r| r.serialized_rows).unwrap_or_default(),
                        Some(
                            googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::append_rows_request::Rows::ArrowRows(_),
                        )
                        | None => Vec::new(),
                    };
                        let action = replies.lock().await.pop_front().unwrap_or(default_action);
                        if !matches!(action, ScriptedBigQueryAction::Unavailable) {
                            appends.lock().await.push(ObservedBigQueryAppend {
                                write_stream: active_stream.clone(),
                                rows,
                                bearer_token: request_bearer.clone(),
                            });
                        }
                        match action {
                            ScriptedBigQueryAction::Confirm => {
                                let response = AppendRowsResponse {
                                    response: Some(AppendResponse::AppendResult(AppendResult {
                                        offset: None,
                                    })),
                                    ..AppendRowsResponse::default()
                                };
                                Ok(Some((response, (incoming, active_stream))))
                            }
                            ScriptedBigQueryAction::DropAfterAccept => Ok(None),
                            ScriptedBigQueryAction::RejectRow1FieldsError => {
                                let response = AppendRowsResponse {
                                    row_errors: vec![RowError {
                                        index: 1,
                                        code: i32::from(RowErrorCode::FieldsError),
                                        message: "row 1 rejected by BigQuery".to_owned(),
                                    }],
                                    response: None,
                                    ..AppendRowsResponse::default()
                                };
                                Ok(Some((response, (incoming, active_stream))))
                            }
                            ScriptedBigQueryAction::Unavailable => {
                                Err(TonicStatus::unavailable("BigQuery peer unavailable"))
                            }
                            ScriptedBigQueryAction::StallForever => {
                                std::future::pending::<()>().await;
                                Ok(None)
                            }
                        }
                    }
                },
            );
            let stream: futures_util::stream::BoxStream<
                'static,
                Result<AppendRowsResponse, TonicStatus>,
            > = Box::pin(stream);
            Ok(TonicResponse::new(stream))
        })
    }
}

#[then(
    expr = "the controlled BigQuery peer eventually received exactly 3 appends where append 2 and \
            append 3 carry the same unresolved batch and append 1 was never repeated"
)]
async fn then_controlled_bigquery_peer_observed_exact_lost_reply_retry(world: &mut ScenarioWorld) {
    let observed = world
        .bigquery_peer
        .as_ref()
        .expect("controlled BigQuery peer must be running")
        .observed_appends
        .clone();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        nervix_primitives::task::consume_budget().await;
        let snapshot = observed.lock().await.clone();
        if snapshot.len() >= 3 {
            assert_eq!(
                snapshot.len(),
                3,
                "expected exactly 3 appends (batch 1 confirmed, batch 2 lost reply, batch 2 \
                 retried)"
            );
            assert_ne!(
                snapshot[0].rows, snapshot[1].rows,
                "batch 1 and batch 2 must be distinct batches"
            );
            assert_eq!(
                snapshot[1].rows, snapshot[2].rows,
                "the retried append must repeat only the unresolved second batch intact"
            );
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "controlled BigQuery peer did not observe 3 appends in time; observed {}",
                snapshot.len()
            );
        }
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    expr = "the controlled BigQuery peer eventually received 2 appends where append 2 repeats \
            rows 0 and 2 of append 1 in order"
)]
async fn then_controlled_bigquery_peer_observed_row_error_reoffer(world: &mut ScenarioWorld) {
    let observed = world
        .bigquery_peer
        .as_ref()
        .expect("controlled BigQuery peer must be running")
        .observed_appends
        .clone();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        nervix_primitives::task::consume_budget().await;
        let snapshot = observed.lock().await.clone();
        if snapshot.len() >= 2 {
            assert_eq!(snapshot.len(), 2, "expected exactly 2 appends");
            assert_eq!(
                snapshot[0].rows.len(),
                3,
                "first append must carry all 3 rows"
            );
            assert_eq!(
                snapshot[1].rows,
                vec![snapshot[0].rows[0].clone(), snapshot[0].rows[2].clone()],
                "second append must reoffer exactly unaffected rows 0 and 2 in order"
            );
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "controlled BigQuery peer did not observe 2 appends in time; observed {}",
                snapshot.len()
            );
        }
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

#[then(
    expr = "the controlled BigQuery peer eventually receives an append for table {string} \
            authenticated with token {string}"
)]
async fn then_controlled_bigquery_peer_receives_table_and_token(
    world: &mut ScenarioWorld,
    table: String,
    token: String,
) {
    let table = expand_placeholders(world, &table);
    let token = expand_placeholders(world, &token);
    let needle = format!("/tables/{table}/streams/_default");
    let observed = world
        .bigquery_peer
        .as_ref()
        .expect("controlled BigQuery peer must be running")
        .observed_appends
        .clone();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        nervix_primitives::task::consume_budget().await;
        let snapshot = observed.lock().await.clone();
        if snapshot
            .iter()
            .any(|append| append.write_stream.ends_with(&needle) && append.bearer_token == token)
        {
            return;
        }
        if Instant::now() >= deadline {
            let summary: Vec<_> = snapshot
                .iter()
                .map(|a| {
                    (
                        a.write_stream.as_str(),
                        a.bearer_token.as_str(),
                        a.rows.len(),
                    )
                })
                .collect();
            panic!(
                "controlled BigQuery peer did not observe append for table '{table}' with token \
                 '{token}' in time; observed: {summary:?}"
            );
        }
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}
