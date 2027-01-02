//! Outside the layer order: contract tests of the scripted BigQuery replies.
//!
//! - **Owns.** Independent observations of request checks and controlled responses.
//! - **Depends on.** The local script peer and maintained HTTP and Storage Write API clients.
//! - **Must not know.** The feature that will consume these fixtures.

use std::io;

use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse, RowError, TableFieldSchema, TableSchema,
    append_rows_response::{AppendResult, Response},
    big_query_write_client::BigQueryWriteClient,
};
use meticulous::ResultExt as _;
use nervix_primitives::sync::oneshot;
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment,
    bigquery::{
        REQUEST_TIMEOUT, authorize,
        peer::{Peer, ReplyTime, RestBody, RestStep, WriteReply, WriteStep},
    },
};
use prost_types::{
    DescriptorProto, FieldDescriptorProto,
    field_descriptor_proto::{Label, Type},
};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tonic::{
    Code, Request, Status,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use super::write::append;

const SYNTHETIC_AUTHORIZATION: &str = "Bearer nervix-test-bigquery";

#[nervix_primitives::test]
async fn bigquery_rest_peer_controls_identity_jobs_and_pages() {
    let mut environment =
        DependencyEnvironment::new("bigquery-rest-script", ContainerMode::Ephemeral);
    let result = rest_script(&mut environment).await;
    let shutdown = environment.shutdown().await;
    result.assured("the scripted BigQuery REST responses and request checks must agree");
    shutdown.assured("the scripted REST environment cleans up");
}

async fn rest_script(environment: &mut DependencyEnvironment) -> io::Result<()> {
    let mut steps = RestExamples::steps();
    let (received, observed) = oneshot::channel();
    let (release, delayed) = oneshot::channel();
    let job = json!({"query": "SELECT 1", "useLegacySql": false});
    steps.push(RestStep {
        method: Method::POST,
        target: "/queries".to_owned(),
        authorization: Some(SYNTHETIC_AUTHORIZATION),
        request_body: Some(job.clone()),
        received: Some(received),
        timing: ReplyTime::OnRelease(delayed),
        status: StatusCode::OK,
        response: RestBody::Json(json!({"rows": [{"f": [{"v": "1"}]}]})),
    });
    let peer = environment.start_bigquery_peer(steps, Vec::new()).await?;
    let client = Client::builder()
        .no_proxy()
        .http1_only()
        .redirect(reqwest::redirect::Policy::none())
        .tls_certs_only([
            reqwest::Certificate::from_pem(peer.authority()).map_err(io::Error::other)?
        ])
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(io::Error::other)?;
    let origin = peer.origin();
    let bad_destination = client
        .get(origin.join("/v1/token").map_err(io::Error::other)?)
        .header(reqwest::header::HOST, "unexpected.test")
        .send()
        .await
        .map_err(io::Error::other)?;
    assert_eq!(bad_destination.status(), StatusCode::MISDIRECTED_REQUEST);
    RestExamples::observe(&client, origin).await?;
    let mut request = Box::pin(
        client
            .post(origin.join("/queries").map_err(io::Error::other)?)
            .header(reqwest::header::AUTHORIZATION, SYNTHETIC_AUTHORIZATION)
            .json(&job)
            .send(),
    );
    nervix_primitives::select! {
        received = observed => received.assured("the peer checks the posted query before releasing the reply"),
        _ = &mut request => panic!("the BigQuery response arrived before release"),
    }
    release
        .send(())
        .assured("the REST reply waits on the test's release");
    let reply = request.await.map_err(io::Error::other)?;
    assert_eq!(reply.status(), StatusCode::OK);
    let body: Value = reply.json().await.map_err(io::Error::other)?;
    assert_eq!(body["rows"][0]["f"][0]["v"], "1");
    peer.close().await
}

struct RestExamples;

impl RestExamples {
    fn steps() -> Vec<RestStep> {
        vec![
            Self::reply(
                Method::POST,
                "/v1/token",
                None,
                StatusCode::OK,
                json!({"access_token":"renewed-test-token","expires_in":3600}),
            ),
            Self::reply(
                Method::GET,
                "/jobs/job",
                Some("Bearer expired-test-token"),
                StatusCode::UNAUTHORIZED,
                json!({"error":{"message":"expired"}}),
            ),
            Self::reply(
                Method::GET,
                "/jobs/job",
                Some(SYNTHETIC_AUTHORIZATION),
                StatusCode::FORBIDDEN,
                json!({"error":{"errors":[{"reason":"accessDenied"}]}}),
            ),
            Self::reply(
                Method::GET,
                "/jobs/job",
                Some("Bearer renewed-test-token"),
                StatusCode::OK,
                json!({"status":{"state":"RUNNING"}}),
            ),
            Self::reply(
                Method::POST,
                "/jobs/job/cancel",
                Some("Bearer renewed-test-token"),
                StatusCode::OK,
                json!({"job":{"status":{"state":"DONE","errorResult":{"reason":"stopped"}}}}),
            ),
            Self::reply(
                Method::POST,
                "/jobs",
                Some(SYNTHETIC_AUTHORIZATION),
                StatusCode::CONFLICT,
                json!({"error":{"errors":[{"reason":"duplicate"}]}}),
            ),
            Self::reply(
                Method::POST,
                "/jobs",
                Some(SYNTHETIC_AUTHORIZATION),
                StatusCode::TOO_MANY_REQUESTS,
                json!({"error":{"errors":[{"reason":"quotaExceeded"}]}}),
            ),
            Self::reply(
                Method::POST,
                "/jobs",
                Some(SYNTHETIC_AUTHORIZATION),
                StatusCode::FORBIDDEN,
                json!({"error":{"errors":[{"reason":"billingTierLimitExceeded"}]}}),
            ),
            Self::reply(
                Method::GET,
                "/queries/job?pageToken=next",
                Some(SYNTHETIC_AUTHORIZATION),
                StatusCode::NOT_FOUND,
                json!({"error":{"errors":[{"reason":"notFound"}]}}),
            ),
            RestStep {
                response: RestBody::Malformed(b"{\"rows\":[".to_vec()),
                ..Self::reply(
                    Method::GET,
                    "/queries/job",
                    Some(SYNTHETIC_AUTHORIZATION),
                    StatusCode::OK,
                    Value::Null,
                )
            },
        ]
    }

    fn reply(
        method: Method,
        target: &str,
        authorization: Option<&'static str>,
        status: StatusCode,
        body: Value,
    ) -> RestStep {
        RestStep {
            method,
            target: target.to_owned(),
            authorization,
            request_body: None,
            received: None,
            timing: ReplyTime::Now,
            status,
            response: RestBody::Json(body),
        }
    }

    async fn observe(client: &Client, origin: &reqwest::Url) -> io::Result<()> {
        for step in Self::steps() {
            let mut request = client.request(
                step.method,
                origin.join(&step.target).map_err(io::Error::other)?,
            );
            if let Some(authorization) = step.authorization {
                request = request.header(reqwest::header::AUTHORIZATION, authorization);
            }
            let response = request.send().await.map_err(io::Error::other)?;
            assert_eq!(response.status(), step.status, "{}", step.target);
            match step.response {
                RestBody::Json(expected) => assert_eq!(
                    response.json::<Value>().await.map_err(io::Error::other)?,
                    expected
                ),
                RestBody::Malformed(bytes) => assert_eq!(
                    response.bytes().await.map_err(io::Error::other)?.as_ref(),
                    bytes
                ),
                RestBody::Empty => {
                    assert!(response.bytes().await.map_err(io::Error::other)?.is_empty())
                }
                RestBody::EndsConnection(_) => panic!("every example is answered"),
            }
        }
        Ok(())
    }
}

/// A step can end a connection instead of answering its request. The client finds the text of that
/// ending in its error, and its next request opens another connection and gets the next answer.
#[nervix_primitives::test]
async fn bigquery_rest_peer_ends_a_connection_with_its_text() {
    let mut environment =
        DependencyEnvironment::new("bigquery-ended-connection", ContainerMode::Ephemeral);
    let result = ended_connection(&mut environment).await;
    let shutdown = environment.shutdown().await;
    result.assured("the scripted ending and the answer after it must agree");
    shutdown.assured("the scripted REST environment cleans up");
}

async fn ended_connection(environment: &mut DependencyEnvironment) -> io::Result<()> {
    const TEXT: &str = "too many readings";
    let answer = || {
        RestExamples::reply(
            Method::GET,
            "/tables/readings",
            Some(SYNTHETIC_AUTHORIZATION),
            StatusCode::OK,
            json!({"id": "readings"}),
        )
    };
    let steps = vec![
        RestStep {
            response: RestBody::EndsConnection(TEXT),
            ..answer()
        },
        answer(),
    ];
    let peer = environment.start_bigquery_peer(steps, Vec::new()).await?;
    let client = Client::builder()
        .no_proxy()
        .tls_certs_only([
            reqwest::Certificate::from_pem(peer.authority()).map_err(io::Error::other)?
        ])
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(io::Error::other)?;
    let table = peer
        .origin()
        .join("/tables/readings")
        .map_err(io::Error::other)?;
    let request = || {
        client
            .get(table.clone())
            .header(reqwest::header::AUTHORIZATION, SYNTHETIC_AUTHORIZATION)
            .send()
    };
    let ended = request()
        .await
        .expect_err("the peer ends the connection instead of answering");
    assert!(format!("{ended:?}").contains(TEXT), "{ended:?}");
    let answered = request().await.map_err(io::Error::other)?;
    assert_eq!(answered.status(), StatusCode::OK);
    assert_eq!(
        answered.json::<Value>().await.map_err(io::Error::other)?,
        json!({"id": "readings"})
    );
    peer.close().await
}

#[nervix_primitives::test]
async fn bigquery_storage_peer_distinguishes_confirmation_refusal_and_lost_replies() {
    let mut environment =
        DependencyEnvironment::new("bigquery-write-script", ContainerMode::Ephemeral);
    let result = write_script(&mut environment).await;
    let shutdown = environment.shutdown().await;
    result.assured("the scripted BigQuery Storage Write responses and request checks must agree");
    shutdown.assured("the scripted Storage Write environment cleans up");
}

async fn write_script(environment: &mut DependencyEnvironment) -> io::Result<()> {
    let request = probe_append();
    let confirmed = AppendRowsResponse {
        updated_schema: Some(TableSchema {
            fields: vec![TableFieldSchema {
                name: "added_by_test".to_owned(),
                ..TableFieldSchema::default()
            }],
        }),
        response: Some(Response::AppendResult(AppendResult { offset: None })),
        ..AppendRowsResponse::default()
    };
    let rejected = AppendRowsResponse {
        row_errors: vec![RowError {
            index: 1,
            message: "invalid second fixture row".to_owned(),
            ..RowError::default()
        }],
        ..AppendRowsResponse::default()
    };
    let (accepted, acceptance) = oneshot::channel();
    let (stalled, reception) = oneshot::channel();
    let steps = vec![
        write_step(&request, WriteReply::Message(confirmed.clone())),
        write_step(&request, WriteReply::Message(rejected.clone())),
        write_step(
            &request,
            WriteReply::Failure(Status::unauthenticated("expired synthetic token")),
        ),
        write_step(&request, WriteReply::DisconnectBeforeAcceptance),
        write_step(&request, WriteReply::DisconnectAfterAcceptance(accepted)),
        write_step(&request, WriteReply::EndWithoutReply),
        write_step(&request, WriteReply::Malformed(vec![0x80])),
        WriteStep {
            received: Some(stalled),
            timing: ReplyTime::Stalled,
            ..write_step(&request, WriteReply::EndWithoutReply)
        },
    ];
    let peer = environment.start_bigquery_peer(Vec::new(), steps).await?;
    assert_eq!(
        first_reply(&peer, request.clone())
            .await
            .map_err(io::Error::other)?,
        Some(confirmed)
    );
    assert_eq!(
        first_reply(&peer, request.clone())
            .await
            .map_err(io::Error::other)?,
        Some(rejected)
    );
    let error = first_reply(&peer, request.clone())
        .await
        .expect_err("an expired token must be refused");
    assert_eq!(error.code(), Code::Unauthenticated);
    assert!(first_reply(&peer, request.clone()).await.is_err());
    assert!(first_reply(&peer, request.clone()).await.is_err());
    acceptance
        .await
        .assured("the peer accepted the write whose reply was lost");
    assert!(
        first_reply(&peer, request.clone())
            .await
            .map_err(io::Error::other)?
            .is_none()
    );
    assert!(first_reply(&peer, request.clone()).await.is_err());
    let mut wait = Box::pin(first_reply(&peer, request));
    nervix_primitives::select! {
        received = reception => received.assured("the stalled append reaches the peer"),
        _ = &mut wait => panic!("the stalled append received a terminal reply"),
    }
    drop(wait);
    peer.close().await
}

fn probe_append() -> AppendRowsRequest {
    let descriptor = DescriptorProto {
        name: Some("ScriptRow".to_owned()),
        field: vec![FieldDescriptorProto {
            name: Some("value".to_owned()),
            number: Some(1),
            label: Some(Label::Optional.into()),
            r#type: Some(Type::Int64.into()),
            ..FieldDescriptorProto::default()
        }],
        ..DescriptorProto::default()
    };
    append(
        "projects/nervix-test/datasets/example/tables/readings/streams/_default",
        Some(descriptor),
        vec![vec![8, 42], vec![8, 43]],
    )
}

fn write_step(request: &AppendRowsRequest, reply: WriteReply) -> WriteStep {
    WriteStep {
        authorization: Some(SYNTHETIC_AUTHORIZATION),
        request: request.clone(),
        received: None,
        timing: ReplyTime::Now,
        reply,
    }
}

async fn first_reply(
    peer: &Peer,
    append: AppendRowsRequest,
) -> Result<Option<AppendRowsResponse>, Status> {
    let endpoint = Endpoint::from_shared(peer.origin().as_str().to_owned())
        .assured("the test peer has a valid HTTPS origin")
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(peer.authority())))
        .assured("the test peer has a usable authority")
        .connect_timeout(REQUEST_TIMEOUT);
    let channel: Channel = endpoint
        .connect()
        .await
        .map_err(|_| Status::unavailable("the test peer did not accept the connection"))?;
    let mut client = BigQueryWriteClient::new(channel);
    let mut request = Request::new(futures_util::stream::iter([append]));
    request.set_timeout(REQUEST_TIMEOUT);
    authorize(&mut request);
    let mut response = client.append_rows(request).await?.into_inner();
    response.message().await
}
