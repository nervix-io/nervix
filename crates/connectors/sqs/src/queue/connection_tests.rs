//! How an SQS client reaches the service, observed against a local DNS authority and loopback
//! listeners that stand in for the service's addresses.
//!
//! A stand-in answers every request with one canned answer of the AWS JSON protocol and closes the
//! connection after it, so each request opens a new connection. The real service, and the HTTPS
//! clients' certificate checks, are the Cucumber suite's.

use std::{
    net::{IpAddr, Ipv4Addr},
    num::NonZeroUsize,
    time::Duration,
};

use aws_sdk_sqs::{
    error::{ErrorMetadata, SdkError},
    operation::get_queue_url::GetQueueUrlError,
    types::error::QueueDoesNotExist,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector as _, ClientConfigError, ClientConfigKey, DeadlineElapsed,
    EmitterConnector as _, EmitterLifecycle as _, EmitterOpenError, EmitterRecord, EmitterRecordId,
    EmitterResume, EmitterWriteError, EntityVerificationError, EntityVerificationResult,
    HostServiceError, IngestorBatch, IngestorBatchRequest, IngestorConnector as _, IngestorError,
    IngestorHost, IngestorReadCancellation, IngestorResume, MissingExternalEntity, PemDamage,
    RecordEmitter as _, TlsClientConfigError,
};
use nervix_connector_fake::{DamagedKeyFile, FakeEmitterHost, FakeIngestorHost};
use nervix_dns::{DnsConfiguration, DnsLookupError, DnsLookupFailure, DnsResolver, NameServers};
use nervix_models::{
    ClientConfigEntry, ConnectorOutcome, ExternalErrorCode, RejectedErrorClass,
    SQS_EMITTER_OUTCOMES, SqsQueueName, SqsSend, Timestamp,
};
use nervix_primitives::{
    net::{TcpListener, TcpSocket, TcpStream},
    task::JoinHandle,
};
use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::queue::{
    BatchEntryFailure, InvalidSqsClientKey, SQS, SqsPublishError, SqsQueueEmitter,
    SqsQueueEmitterConfig, SqsQueueIngestor, SqsQueueIngestorError, SqsQueueIngestorPlan,
    UnresolvedBatch,
    address::{MissingSqsQueueUrl, QueueAddress, SQS_QUEUE},
    answer::SqsAnswer,
    connection::{SqsClientConfig, SqsRequest, SqsServiceClient},
};

/// The fixture name every check resolves.
const SERVICE: &str = "sqs.nervix.test";
/// The access key every check signs with.
const ACCESS_KEY_ID: &str = "nervix-access-key";
/// The queue every check looks up.
pub(crate) const QUEUE: &str = "orders";

/// A resolver asking one local authority, with the files it was loaded from.
pub(crate) struct Fixture {
    authority: DnsAuthority,
    dns: DnsResolver,
    _files: TempDir,
}

impl Fixture {
    pub(crate) async fn start() -> Self {
        let authority = DnsAuthority::start_on_loopback()
            .await
            .expect("a loopback UDP port is available");
        let files = tempfile::tempdir().expect("a temporary directory can be created");
        let resolver_configuration = files.path().join("resolv.conf");
        let hosts_file = files.path().join("hosts");
        std::fs::write(
            &resolver_configuration,
            "search nervix.test\noptions ndots:1 timeout:1 attempts:1\n",
        )
        .expect("the resolver configuration can be written");
        std::fs::write(&hosts_file, "").expect("the hosts file can be written");
        let dns = DnsResolver::load(
            DnsConfiguration {
                resolver_configuration,
                hosts_file,
                name_servers: NameServers::Explicit(vec![authority.address()]),
            },
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the fixture configuration is valid");
        Self {
            authority,
            dns,
            _files: files,
        }
    }

    pub(crate) fn dns(&self) -> DnsResolver {
        self.dns.clone()
    }

    /// The handle of one ingestor on a node whose resolver is this fixture's: the one service an
    /// SQS ingestor takes from its node when it opens.
    pub(crate) fn ingestor_host(&self) -> IngestorHost {
        FakeIngestorHost::default().with_dns(self.dns()).host()
    }

    fn answer(&self, addresses: Vec<IpAddr>) {
        self.authority.set(
            SERVICE,
            DnsAnswer::Addresses {
                addresses,
                ttl: Duration::from_secs(30),
            },
        );
    }
}

/// The entries of a client for `endpoint` that signs with a known access key.
pub(crate) fn client_config(endpoint: &str) -> Vec<ClientConfigEntry> {
    let entry = |key: &str, value: &str| ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    };
    vec![
        entry("endpoint", endpoint),
        entry("region", "us-east-1"),
        entry("access_key_id", ACCESS_KEY_ID),
        entry("secret_access_key", "nervix-secret"),
    ]
}

/// What a stand-in service answers each request with.
#[derive(Clone, Copy, Debug)]
pub(crate) enum QueueAnswer {
    /// The URL of the queue, as a `GetQueueUrl` answer.
    Url,
    /// A `GetQueueUrl` answer without the queue's URL.
    NoUrl,
    /// AWS's refusal for a queue it does not have: the JSON protocol's error type, and the
    /// query-compatible code the SDK classifies the answer by.
    DoesNotExist,
    /// The same refusal from an SQS-compatible service that sends only the JSON protocol's error
    /// type, as ElasticMQ does.
    DoesNotExistByType,
    /// AWS's refusal of a request the client's credentials are not allowed: the JSON protocol's
    /// error type of its access check, and the query-compatible code the SDK names it by.
    AccessDenied,
    /// The refusal of the message a `SendMessage` request carried, by a code that covers several
    /// refusals and the text that tells this one apart.
    RefusedMessage,
    /// A `SendMessageBatch` answer that refuses its one entry as [`Self::RefusedMessage`] refuses
    /// a whole request.
    RefusedEntry,
    /// A batch the service partly accepted before refusing an entry over access to the key.
    BatchKeyAccessDenied,
    /// A `SendMessage` answer that took the message.
    Sent,
    /// A `SendMessageBatch` answer that took its one entry.
    SentEntry,
    /// AWS's refusal of a request beyond the rate it takes, which holds the request back for now.
    Throttled,
    /// A `SendMessageBatch` answer that fails its one entry on the service's own side.
    EntryFailedByService,
    /// A batch answer with one success, one refusal, one temporary failure and one omission.
    PartialBatch,
}

/// What the service's message repeats of the request, which no report may show.
const REPEATED_PAYLOAD: &str = "payload-7f3a";

impl QueueAnswer {
    /// The body of every refusal for a queue the service does not have.
    const DOES_NOT_EXIST_BODY: &str = concat!(
        r#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","#,
        r#""message":"The specified queue does not exist."}"#
    );

    /// The message the service refuses a message's body with, which repeats what the body holds.
    const REFUSED_MESSAGE: &str =
        "One or more parameters are invalid. Reason: Message body must not hold payload-7f3a.";

    /// The whole HTTP response, after which the stand-in closes the connection.
    fn response(self) -> String {
        match self {
            Self::Url => {
                let body = format!(r#"{{"QueueUrl":"http://{SERVICE}/000000000000/{QUEUE}"}}"#);
                Self::http_response("200 OK", "", &body)
            }
            Self::NoUrl => Self::http_response("200 OK", "", "{}"),
            Self::DoesNotExist => Self::http_response(
                "400 Bad Request",
                "x-amzn-query-error: AWS.SimpleQueueService.NonExistentQueue;Sender\r\n",
                Self::DOES_NOT_EXIST_BODY,
            ),
            Self::DoesNotExistByType => {
                Self::http_response("400 Bad Request", "", Self::DOES_NOT_EXIST_BODY)
            }
            Self::AccessDenied => Self::http_response(
                "400 Bad Request",
                "x-amzn-query-error: AccessDenied;Sender\r\n",
                concat!(
                    r#"{"__type":"com.amazon.coral.service#AccessDeniedException","#,
                    r#""message":"User: nervix is not authorized to perform this action"}"#
                ),
            ),
            Self::RefusedMessage => {
                let body = format!(
                    r#"{{"__type":"com.amazonaws.sqs#InvalidParameterValue","message":"{}"}}"#,
                    Self::REFUSED_MESSAGE
                );
                Self::http_response(
                    "400 Bad Request",
                    "x-amzn-query-error: InvalidParameterValue;Sender\r\n",
                    &body,
                )
            }
            Self::RefusedEntry => {
                let body = format!(
                    r#"{{"Successful":[],"Failed":[{{"Id":"m0","SenderFault":true,"Code":"InvalidParameterValue","Message":"{}"}}]}}"#,
                    Self::REFUSED_MESSAGE
                );
                Self::http_response("200 OK", "", &body)
            }
            Self::BatchKeyAccessDenied => Self::http_response(
                "200 OK",
                "",
                concat!(
                    r#"{"Successful":[{"Id":"m0","MessageId":"sent","MD5OfMessageBody":"unchecked"}],"#,
                    r#""Failed":[{"Id":"m1","SenderFault":true,"Code":"KMS.AccessDeniedException"}]}"#
                ),
            ),
            Self::Sent => Self::http_response(
                "200 OK",
                "",
                r#"{"MessageId":"message-1","MD5OfMessageBody":"unchecked"}"#,
            ),
            Self::SentEntry => Self::http_response(
                "200 OK",
                "",
                r#"{"Successful":[{"Id":"m0","MessageId":"message-1","MD5OfMessageBody":"unchecked"}],"Failed":[]}"#,
            ),
            Self::Throttled => Self::http_response(
                "400 Bad Request",
                "x-amzn-query-error: RequestThrottled;Sender\r\n",
                concat!(
                    r#"{"__type":"com.amazonaws.sqs#RequestThrottled","#,
                    r#""message":"Rate exceeded"}"#
                ),
            ),
            Self::EntryFailedByService => Self::http_response(
                "200 OK",
                "",
                r#"{"Successful":[],"Failed":[{"Id":"m0","SenderFault":false,"Code":"InternalError","Message":"We encountered an internal error."}]}"#,
            ),
            Self::PartialBatch => Self::http_response(
                "200 OK",
                "",
                concat!(
                    r#"{"Successful":[{"Id":"m0","MessageId":"message-1","MD5OfMessageBody":"unchecked"}],"#,
                    r#""Failed":[{"Id":"m1","SenderFault":true,"Code":"InvalidMessageContents"},"#,
                    r#"{"Id":"m2","SenderFault":false,"Code":"ServiceUnavailable","Message":"payload-7f3a"}]}"#
                ),
            ),
        }
    }

    fn http_response(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: \
             application/x-amz-json-1.0\r\n{headers}Content-Length: {}\r\nConnection: \
             close\r\n\r\n{body}",
            body.len()
        )
    }
}

/// A service on `listener` that answers `connections` connections, one request each, with
/// `answer`, and returns the requests as they arrived. It stops listening after the last one.
pub(crate) fn stand_in(
    listener: TcpListener,
    connections: usize,
    answer: QueueAnswer,
) -> JoinHandle<Vec<String>> {
    nervix_primitives::task::spawn(async move {
        let mut requests = Vec::with_capacity(connections);
        for _ in 0..connections {
            let (stream, _) = listener
                .accept()
                .await
                .expect("the client under test dials this listener");
            requests.push(answer_request(stream, answer).await);
        }
        requests
    })
}

async fn answer_request(mut stream: TcpStream, answer: QueueAnswer) -> String {
    let request = read_request(&mut stream).await;
    stream
        .write_all(answer.response().as_bytes())
        .await
        .expect("the client under test waits for the response");
    request
}

/// Reads one whole request from `stream`: its head and the body its `Content-Length` announces.
pub(crate) async fn read_request(stream: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut buffer = [0_u8; 4_096];
    while !holds_whole_request(&request) {
        let read = stream
            .read(&mut buffer)
            .await
            .expect("reading a loopback request cannot fail");
        if read == 0 {
            break;
        }
        request.extend_from_slice(&buffer[..read]);
    }
    String::from_utf8_lossy(&request).into_owned()
}

/// Whether `request` holds its whole head and the whole body its `Content-Length` announces.
fn holds_whole_request(request: &[u8]) -> bool {
    let text = String::from_utf8_lossy(request);
    let Some(head_length) = text.find("\r\n\r\n") else {
        return false;
    };
    let head = text[..head_length].to_ascii_lowercase();
    let mut body_length = 0;
    for line in head.lines() {
        if let Some(value) = line.strip_prefix("content-length:") {
            body_length = value
                .trim()
                .parse::<usize>()
                .expect("the SDK announces a numeric body length");
        }
    }
    request.len() >= head_length + 4 + body_length
}

/// The headers `request` signed, from its SigV4 `Authorization` header.
fn signed_headers(request: &str) -> Vec<String> {
    let head = request.to_ascii_lowercase();
    let authorization = head
        .lines()
        .find(|line| line.starts_with("authorization:"))
        .expect("every request is signed");
    let signed = authorization
        .split("signedheaders=")
        .nth(1)
        .expect("a SigV4 authorization names the headers it signed");
    let signed = signed
        .split(',')
        .next()
        .expect("splitting yields at least one part");
    let mut names = Vec::new();
    for name in signed.split(';') {
        names.push(name.trim().to_string());
    }
    names
}

fn message_of<C>(report: &error_stack::Report<C>) -> Option<&str> {
    report
        .frames()
        .find_map(|frame| frame.downcast_ref::<String>())
        .map(String::as_str)
}

/// Looks `QUEUE` up through `client` as an emitter's verification does, and returns the URL the
/// lookup resolved.
async fn look_up(
    client: &SqsServiceClient,
) -> error_stack::Result<String, EntityVerificationError> {
    let mut address = QueueAddress::Unresolved;
    address.look_up(client, QUEUE, SQS_EMITTER_OUTCOMES).await?;
    let url = address
        .resolved()
        .verified("a lookup that succeeded resolved the address");
    Ok(url.to_owned())
}

/// What the host's verification of `ingestor`'s queue finds once a resume made it ready: nothing
/// where the ingestor holds its queue's URL, and what its lookup found otherwise.
async fn verify_ingestor(
    ingestor: &mut SqsQueueIngestor,
    host: &IngestorHost,
) -> Option<EntityVerificationResult> {
    let verification = ingestor.verify_entity(host)?;
    Some(verification.await)
}

/// What the host's verification of `emitter`'s queue finds once a resume made it ready, as
/// [`verify_ingestor`] reads an ingestor's.
async fn verify_emitter(emitter: &mut SqsQueueEmitter) -> Option<EntityVerificationResult> {
    let verification = emitter.verify_entity()?;
    Some(verification.await)
}

/// The verification failure of a lookup that decided nothing about `QUEUE`.
fn undecided() -> EntityVerificationError {
    EntityVerificationError::Unavailable {
        kind: SQS_QUEUE,
        name: QUEUE.to_string(),
    }
}

/// A listener on a loopback port, and the port.
pub(crate) async fn loopback() -> (TcpListener, u16) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    (listener, port)
}

/// An emitter sending `send` requests through `client` to `QUEUE` at the stand-in on `port`, whose
/// URL its verification already resolved.
fn emitter_of(client: SqsServiceClient, port: u16, send: SqsSend) -> SqsQueueEmitter {
    SqsQueueEmitter {
        client,
        address: QueueAddress::Resolved(format!("http://127.0.0.1:{port}/000000000000/{QUEUE}")),
        queue: SqsQueueName::parse(QUEUE).assured("fixture queue name is valid"),
        send,
    }
}

/// The one record every publish check sends.
fn the_record() -> EmitterRecord {
    record_with_id(0)
}

fn record_with_id(id: usize) -> EmitterRecord {
    EmitterRecord::new(
        EmitterRecordId::new(id),
        None,
        b"{\"user_id\":42}".to_vec(),
        Vec::new(),
        Timestamp::from_unix_nanos(0),
    )
}

#[nervix_primitives::test]
async fn requests_reach_the_answer_that_accepts_signed_for_the_configured_host() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    // Nothing listens on the first answer, so it refuses the connection and the next is dialled.
    fixture.answer(vec![
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
    ]);
    let service = stand_in(listener, 2, QueueAnswer::Url);
    let config = client_config(&format!("http://{SERVICE}:{port}"));

    let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect("the emitter client configuration is valid");
    let queue_url = look_up(&client)
        .await
        .expect("the answer that accepts returns the queue URL");
    assert_eq!(queue_url, format!("http://{SERVICE}/000000000000/{QUEUE}"));
    let host = fixture.ingestor_host();
    let mut ingestor = open_ingestor(&config, &host).await;
    verify_ingestor(&mut ingestor, &host)
        .await
        .expect("an ingestor that has not resolved its queue looks it up")
        .expect("the ingestor reaches the same answer");

    let requests = service.await.expect("the stand-in does not panic");
    assert_eq!(requests.len(), 2);
    for request in requests {
        let head = request.to_ascii_lowercase();
        assert!(
            head.contains(&format!("\r\nhost: {SERVICE}:{port}\r\n")),
            "the request keeps the configured authority: {request}"
        );
        assert!(
            head.contains("x-amz-target: amazonsqs.getqueueurl"),
            "{request}"
        );
        assert!(
            head.contains(&format!(
                "credential={}/",
                ACCESS_KEY_ID.to_ascii_lowercase()
            )),
            "the request is signed with the configured credentials: {request}"
        );
        assert!(head.contains("/us-east-1/sqs/aws4_request"), "{request}");
        assert!(
            signed_headers(&request).contains(&"host".to_string()),
            "the signature covers the configured host: {request}"
        );
    }
    assert!(fixture.authority.questions_for(SERVICE) > 0);
}

#[nervix_primitives::test]
async fn a_literal_endpoint_is_dialled_without_a_lookup() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let service = stand_in(listener, 1, QueueAnswer::Url);

    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");
    look_up(&client)
        .await
        .expect("the literal address returns the queue URL");

    let requests = service.await.expect("the stand-in does not panic");
    assert!(
        requests[0]
            .to_ascii_lowercase()
            .contains(&format!("\r\nhost: 127.0.0.1:{port}\r\n")),
        "{}",
        requests[0]
    );
    assert_eq!(fixture.authority.total_questions(), 0);
}

#[nervix_primitives::test]
async fn a_host_that_does_not_resolve_is_the_typed_cause_of_the_queue_lookup_failure() {
    let fixture = Fixture::start().await;
    fixture.authority.set(
        SERVICE,
        DnsAnswer::NameNotFound {
            negative_ttl: Duration::from_secs(30),
        },
    );
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://{SERVICE}:9324")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");

    let report = look_up(&client)
        .await
        .expect_err("a host that does not resolve cannot be reached");

    assert_eq!(report.current_context(), &undecided());
    assert_eq!(
        report
            .downcast_ref::<DnsLookupError>()
            .map(DnsLookupError::failure),
        Some(DnsLookupFailure::NameNotFound)
    );
    assert_eq!(
        message_of(&report),
        Some("SQS GetQueueUrl failed: resolving 'sqs.nervix.test' failed: the name does not exist")
    );
}

#[nervix_primitives::test]
async fn a_refused_connection_is_described_by_its_causes() {
    let fixture = Fixture::start().await;
    let endpoint = RefusedEndpoint::reserve();
    let port = endpoint.port();
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");

    let report = look_up(&client)
        .await
        .expect_err("a closed port refuses the connection");

    assert_eq!(report.current_context(), &undecided());
    assert!(report.downcast_ref::<DnsLookupError>().is_none());
    assert!(
        matches!(
            report.downcast_ref::<SdkError<GetQueueUrlError>>(),
            Some(SdkError::DispatchFailure(_))
        ),
        "the report keeps the original dispatch failure"
    );
    let message = message_of(&report).expect("the failure carries its description");
    assert!(
        message.starts_with("SQS GetQueueUrl failed: dispatch failure: "),
        "{message}"
    );
    assert!(message.contains("tcp connect error"), "{message}");
    // Verification uses the request's safe description for the diagnosis shown by `DESCRIBE`.
    assert_eq!(
        EntityVerificationError::description(&report),
        Some(format!("could not verify SQS queue '{QUEUE}': {message}"))
    );
}

#[nervix_primitives::test]
async fn a_service_response_keeps_its_short_description() {
    let fixture = Fixture::start().await;
    let client = SqsClientConfig::parse(&client_config("http://127.0.0.1:9324"))
        .expect("the client configuration is valid")
        .client(fixture.dns())
        .await;
    let missing = QueueDoesNotExist::builder()
        .message("the queue orders does not exist")
        .build();
    let error = SdkError::<GetQueueUrlError, ()>::service_error(
        GetQueueUrlError::QueueDoesNotExist(missing),
        (),
    );

    let failure = client.failed(SqsRequest::QueueLookup, error);

    assert!(failure.lookup_failure().is_none());
    assert_eq!(failure.description(), "service error");
}

#[nervix_primitives::test]
async fn a_service_answer_is_the_typed_cause_of_the_failure_and_its_code_stays_beside_it() {
    let fixture = Fixture::start().await;
    let client = SqsClientConfig::parse(&client_config("http://127.0.0.1:9324"))
        .expect("the client configuration is valid")
        .client(fixture.dns())
        .await;
    let denied = SdkError::<GetQueueUrlError, ()>::service_error(
        GetQueueUrlError::generic(
            ErrorMetadata::builder()
                .code("AccessDenied")
                .message("not authorized to read payload-7f3a")
                .build(),
        ),
        (),
    );

    let failure = client.failed(SqsRequest::QueueLookup, denied);
    let answer = failure
        .answer()
        .verified("the service named a code")
        .clone();
    let report = failure.report(EntityVerificationError::Refused {
        kind: SQS_QUEUE,
        name: QUEUE.to_string(),
    });

    assert_eq!(answer.external_code().as_str(), "AccessDenied");
    assert_eq!(report.downcast_ref::<SqsAnswer>(), Some(&answer));
    assert!(
        matches!(
            report.downcast_ref::<SdkError<GetQueueUrlError, ()>>(),
            Some(SdkError::ServiceError(_))
        ),
        "the report keeps the original SDK refusal without rendering it"
    );
    assert_eq!(
        report
            .downcast_ref::<ExternalErrorCode>()
            .map(ExternalErrorCode::as_str),
        Some("AccessDenied")
    );
    assert_eq!(
        message_of(&report),
        Some("SQS GetQueueUrl failed: the queue service answered AccessDenied")
    );
    assert!(
        !format!("{report:#}").contains(REPEATED_PAYLOAD)
            && !format!("{report:?}").contains(REPEATED_PAYLOAD),
        "the service's message is never printed: {report:?}"
    );

    let unanswered = SdkError::<GetQueueUrlError, ()>::dispatch_failure(
        aws_sdk_sqs::error::ConnectorError::io("connection refused".into()),
    );
    assert!(
        client
            .failed(SqsRequest::QueueLookup, unanswered)
            .answer()
            .is_none(),
        "a request no response answered has no answer"
    );
}

#[nervix_primitives::test]
async fn an_undecodable_response_keeps_its_cause_without_printing_its_body() {
    let fixture = Fixture::start().await;
    let client = SqsClientConfig::parse(&client_config("http://127.0.0.1:9324"))
        .expect("the client configuration is valid")
        .client(fixture.dns())
        .await;
    let raw = SdkError::<GetQueueUrlError, &str>::response_error(
        std::io::Error::other(REPEATED_PAYLOAD),
        REPEATED_PAYLOAD,
    );
    let report = client
        .failed(SqsRequest::QueueLookup, raw)
        .report(undecided());

    assert!(
        matches!(
            report.downcast_ref::<SdkError<GetQueueUrlError, &str>>(),
            Some(SdkError::ResponseError(_))
        ),
        "the original SDK error is still available by type"
    );
    assert_eq!(
        message_of(&report),
        Some("SQS GetQueueUrl failed: response error")
    );
    assert!(!format!("{report:#}").contains(REPEATED_PAYLOAD));
    assert!(!format!("{report:?}").contains(REPEATED_PAYLOAD));
}

/// A bound endpoint that refuses connections and keeps its address reserved for this check.
pub(crate) struct RefusedEndpoint {
    socket: TcpSocket,
}

impl RefusedEndpoint {
    pub(crate) fn reserve() -> Self {
        let socket = TcpSocket::new_v4().expect("a loopback socket can be created");
        socket
            .bind((Ipv4Addr::LOCALHOST, 0).into())
            .expect("a loopback port is available");
        Self { socket }
    }

    pub(crate) fn port(&self) -> u16 {
        self.socket
            .local_addr()
            .expect("a bound socket has an address")
            .port()
    }
}

#[nervix_primitives::test]
async fn a_refused_endpoint_keeps_its_port_reserved() {
    let endpoint = RefusedEndpoint::reserve();
    let port = endpoint.port();

    assert!(
        TcpListener::bind((Ipv4Addr::LOCALHOST, port))
            .await
            .is_err(),
        "another fixture must not listen on the refused endpoint"
    );
    let error = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .expect_err("a reserved endpoint that does not listen refuses connections");
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
}

#[nervix_primitives::test]
async fn a_send_that_cannot_connect_fails_the_publish_without_answering_a_record() {
    let fixture = Fixture::start().await;
    let endpoint = RefusedEndpoint::reserve();
    let port = endpoint.port();
    for (send, operation) in [
        (
            nervix_models::SqsSend::Single,
            "SQS SendMessage failed: dispatch failure: ",
        ),
        (
            nervix_models::SqsSend::Batch,
            "SQS SendMessageBatch failed: dispatch failure: ",
        ),
    ] {
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);
        let record = EmitterRecord::new(
            EmitterRecordId::new(0),
            None,
            b"{\"user_id\":42}".to_vec(),
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        );

        let outcome = connector.publish(vec![record]).await.into_parts();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let failure = outcome
            .infrastructure_error
            .expect("a refused connection fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SQS.keyword()
            }
        );
        let message = message_of(&failure).expect("the failure carries its description");
        assert!(message.starts_with(operation), "{message}");
        assert!(message.contains("tcp connect error"), "{message}");
    }
}

#[nervix_primitives::test]
async fn a_partial_batch_publish_settles_only_the_answered_records() {
    let fixture = Fixture::start().await;
    let (listener, port) = loopback().await;
    let service = stand_in(listener, 1, QueueAnswer::PartialBatch);
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");
    let mut connector = emitter_of(client, port, SqsSend::Batch);
    let records = (0..4).map(record_with_id).collect();

    let outcome = connector.publish(records).await.into_parts();

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    assert_eq!(outcome.rejected.len(), 1);
    assert_eq!(outcome.rejected[0].id, EmitterRecordId::new(1));
    assert_eq!(
        outcome.rejected[0].error.external_code,
        ExternalErrorCode::new("InvalidMessageContents")
    );
    assert_eq!(
        outcome.rejected[0].error.message,
        "the queue service refused the message with InvalidMessageContents"
    );
    let report = outcome
        .infrastructure_error
        .expect("a temporary failure and an omitted result leave the publish unresolved");
    assert_eq!(
        report.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("ServiceUnavailable").as_ref()
    );
    assert_eq!(
        report
            .downcast_ref::<SqsAnswer>()
            .map(SqsAnswer::external_code),
        ExternalErrorCode::new("ServiceUnavailable")
    );
    let batch = report
        .downcast_ref::<UnresolvedBatch>()
        .expect("the publish failure keeps the typed per-entry reasons");
    assert!(matches!(
        batch.reasons.as_slice(),
        [
            BatchEntryFailure::Failed { index: 2, answer },
            BatchEntryFailure::Omitted { index: 3 },
        ] if answer.code() == "ServiceUnavailable"
    ));
    let description = format!("{report:#}");
    assert!(
        description.contains("SQS batch entry m2 failed with ServiceUnavailable"),
        "{description}"
    );
    assert!(
        description.contains("SQS omitted a result for batch entry m3"),
        "{description}"
    );
    assert!(!description.contains(REPEATED_PAYLOAD));
    assert!(!format!("{report:?}").contains(REPEATED_PAYLOAD));
    service.await.expect("the stand-in does not panic");
}

#[nervix_primitives::test]
async fn a_publish_without_a_verified_queue_url_returns_an_unresolved_record() {
    let fixture = Fixture::start().await;
    let endpoint = RefusedEndpoint::reserve();
    let port = endpoint.port();
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");
    for send in [SqsSend::Single, SqsSend::Batch] {
        let mut connector = emitter_of(client.clone(), port, send);
        connector.address = QueueAddress::Unresolved;

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        let report = outcome
            .infrastructure_error
            .expect("the write has no queue URL");
        assert!(matches!(
            report.downcast_ref::<SqsPublishError>(),
            Some(SqsPublishError::UnresolvedQueueUrl)
        ));
        assert!(format!("{report:#}").contains("the SQS queue URL has not been resolved"));
        assert!(connector.needs_resume());
    }
}

#[nervix_primitives::test]
async fn a_ca_file_that_cannot_be_read_is_a_configuration_failure() {
    let fixture = Fixture::start().await;
    let mut config = client_config("https://sqs.nervix.test:9325");
    config.push(ClientConfigEntry {
        key: "tls_ca_file".to_string(),
        value: "/nonexistent/nervix-sqs-ca.pem".to_string(),
    });

    let report = SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect_err("a CA file that cannot be read fails the emitter configuration");

    assert_eq!(
        report.current_context(),
        &EmitterOpenError::InvalidConfiguration {
            connector: SQS.keyword()
        }
    );
    assert_eq!(
        report
            .downcast_ref::<InvalidSqsClientKey>()
            .map(|invalid| invalid.key),
        Some("tls_ca_file")
    );
    assert!(
        matches!(
            report.downcast_ref::<nervix_connector::ClientConfigError>(),
            Some(nervix_connector::ClientConfigError::ReadTlsFile { label, .. })
                if label == "TLS CA certificate"
        ),
        "the failure names the unreadable file: {report:?}"
    );
    assert_eq!(
        message_of(&report),
        Some(
            "invalid SQS client config key 'tls_ca_file': failed to read TLS CA certificate \
             '/nonexistent/nervix-sqs-ca.pem': No such file or directory (os error 2)"
        ),
        "the emitter leads its report with the whole chain, which DESCRIBE EMITTER shows"
    );
}

fn ingestor_plan(config: &[ClientConfigEntry]) -> SqsQueueIngestorPlan {
    SqsQueueIngestorPlan {
        config: config.to_vec(),
        queue: SqsQueueName::try_from(QUEUE).assured("the fixture queue is named orders"),
    }
}

/// Opens an ingestor instance with the client configuration and the queue every check looks up.
pub(crate) async fn open_ingestor(
    config: &[ClientConfigEntry],
    host: &IngestorHost,
) -> SqsQueueIngestor {
    SqsQueueIngestor::open(ingestor_plan(config), host, 0)
        .await
        .unwrap_or_else(|error| panic!("the ingestor could not open locally: {error:#}"))
}

#[nervix_primitives::test]
async fn an_emitter_keeps_the_queue_url_its_first_verification_resolved() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap_or_else(|error| panic!("could not bind the SQS fixture: {error}"));
    let port = listener
        .local_addr()
        .unwrap_or_else(|error| panic!("could not read the SQS fixture address: {error}"))
        .port();
    fixture.answer(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let service = stand_in(listener, 1, QueueAnswer::Url);

    let plan = SqsQueueEmitterConfig {
        config: client_config(&format!("http://{SERVICE}:{port}")),
        queue: SqsQueueName::try_from(QUEUE).assured("the fixture queue is named orders"),
        send: SqsSend::Single,
    };
    let host = FakeEmitterHost::default().with_dns(fixture.dns()).host();
    let mut emitter = SqsQueueEmitter::open(plan, host)
        .await
        .unwrap_or_else(|error| panic!("the emitter could not open locally: {error:#}"));
    assert_eq!(fixture.authority.questions_for(SERVICE), 0);
    assert!(emitter.needs_resume());
    let resumed = emitter.resume().await;
    assert!(
        matches!(&resumed, Ok(EmitterResume::Ready)),
        "resuming acquires nothing: {resumed:?}"
    );
    let verified = verify_emitter(&mut emitter)
        .await
        .expect("an emitter that has not resolved its queue looks it up");
    assert!(
        verified.is_ok(),
        "the first queue lookup resolves the emitter's queue: {verified:?}"
    );
    assert!(!emitter.needs_resume());
    let requests = service
        .await
        .unwrap_or_else(|error| panic!("the SQS fixture did not finish: {error}"));
    let [request] = requests.as_slice() else {
        panic!("the emitter should send one queue lookup");
    };
    assert!(
        request
            .to_ascii_lowercase()
            .contains("x-amz-target: amazonsqs.getqueueurl")
    );

    let suspended = emitter.suspend().await;
    assert!(
        suspended.is_ok(),
        "suspending the emitter failed: {suspended:?}"
    );
    let resumed = emitter.resume().await;
    assert!(
        matches!(&resumed, Ok(EmitterResume::Ready)),
        "resume must keep the queue URL after the endpoint is gone: {resumed:?}"
    );
    assert!(
        verify_emitter(&mut emitter).await.is_none(),
        "an emitter that holds its queue's URL sends no lookup"
    );
}

/// A request for the next batch, which an ingestor that has not looked its queue up never sends.
pub(crate) fn batch_request() -> IngestorBatchRequest {
    IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    }
}

#[nervix_primitives::test]
async fn an_ingestor_looks_its_queue_up_once_its_first_resume_made_it_ready() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    fixture.answer(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let service = stand_in(listener, 1, QueueAnswer::Url);

    let host = fixture.ingestor_host();
    let mut ingestor =
        open_ingestor(&client_config(&format!("http://{SERVICE}:{port}")), &host).await;

    // Opening built the client alone: it neither resolved the service's name nor polled.
    assert_eq!(fixture.authority.questions_for(SERVICE), 0);
    assert!(ingestor.needs_resume());
    let batch = ingestor
        .next_batch(&host, batch_request(), &IngestorReadCancellation::new())
        .await
        .expect("an ingestor without its queue's URL asks to resume");
    assert!(matches!(batch, IngestorBatch::ResumeRequired));

    assert!(matches!(
        ingestor
            .resume(&host)
            .await
            .expect("resuming acquires nothing"),
        IngestorResume::Ready
    ));
    verify_ingestor(&mut ingestor, &host)
        .await
        .expect("an ingestor that has not resolved its queue looks it up")
        .expect("the stand-in returns the queue URL");
    assert!(!ingestor.needs_resume());
    let requests = service.await.expect("the stand-in does not panic");
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]
            .to_ascii_lowercase()
            .contains("x-amz-target: amazonsqs.getqueueurl"),
        "{}",
        requests[0]
    );
    // The stand-in no longer listens, so only an ingestor that kept the URL is ready again.
    assert!(matches!(
        ingestor
            .resume(&host)
            .await
            .expect("an ingestor that has its queue's URL sends no request"),
        IngestorResume::Ready
    ));
    assert!(
        verify_ingestor(&mut ingestor, &host).await.is_none(),
        "an ingestor that holds its queue's URL sends no lookup"
    );
}

#[nervix_primitives::test]
async fn an_ingestor_that_cannot_reach_the_service_opens_and_fails_its_verification() {
    let fixture = Fixture::start().await;
    let endpoint = RefusedEndpoint::reserve();
    let port = endpoint.port();
    let host = fixture.ingestor_host();
    let mut ingestor =
        open_ingestor(&client_config(&format!("http://127.0.0.1:{port}")), &host).await;

    let report = verify_ingestor(&mut ingestor, &host)
        .await
        .expect("an ingestor that has not resolved its queue looks it up")
        .expect_err("a refused connection cannot return the queue URL");

    assert_eq!(report.current_context(), &undecided());
    assert_eq!(
        report.current_context().outcome(),
        ConnectorOutcome::Transient
    );
    assert!(report.downcast_ref::<DnsLookupError>().is_none());
    let message = message_of(&report).expect("the failure carries its description");
    assert!(
        message.starts_with("SQS GetQueueUrl failed: dispatch failure: "),
        "{message}"
    );
    assert!(
        ingestor.needs_resume(),
        "a failed lookup leaves the ingestor to resume again"
    );
}

#[nervix_primitives::test]
async fn a_queue_the_service_does_not_have_fails_the_verification_of_both_directions_by_name() {
    let fixture = Fixture::start().await;
    for (answer, code) in [
        (
            QueueAnswer::DoesNotExist,
            "AWS.SimpleQueueService.NonExistentQueue",
        ),
        (QueueAnswer::DoesNotExistByType, "QueueDoesNotExist"),
    ] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 2, answer);
        let config = client_config(&format!("http://127.0.0.1:{port}"));
        let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
            .await
            .expect("the emitter client configuration is valid");
        let host = fixture.ingestor_host();
        let mut ingestor = open_ingestor(&config, &host).await;

        let emitter_report = look_up(&client)
            .await
            .expect_err("the service does not have the queue");
        let ingestor_report = verify_ingestor(&mut ingestor, &host)
            .await
            .expect("an ingestor that has not resolved its queue looks it up")
            .expect_err("the service does not have the queue");

        for report in [&emitter_report, &ingestor_report] {
            assert_eq!(
                report.current_context(),
                &EntityVerificationError::Missing(MissingExternalEntity {
                    kind: SQS_QUEUE,
                    name: QUEUE.to_string(),
                }),
                "{answer:?}"
            );
            assert_eq!(
                report.current_context().outcome(),
                ConnectorOutcome::Misconfiguration
            );
            assert_eq!(
                EntityVerificationError::description(report).as_deref(),
                Some("SQS queue 'orders' does not exist"),
                "{answer:?}"
            );
            assert_eq!(
                report
                    .downcast_ref::<ExternalErrorCode>()
                    .map(ExternalErrorCode::as_str),
                Some(code),
                "{answer:?}: the answer's code stays beside the failure"
            );
        }
        assert!(ingestor.needs_resume(), "{answer:?}");
        let requests = service.await.expect("the stand-in does not panic");
        assert_eq!(
            requests.len(),
            2,
            "{answer:?}: the SDK does not retry a refusal the service answered"
        );
    }
}

#[nervix_primitives::test]
async fn a_lookup_the_service_denies_is_a_refused_access_to_the_queue_in_both_directions() {
    let fixture = Fixture::start().await;
    let (listener, port) = loopback().await;
    let service = stand_in(listener, 2, QueueAnswer::AccessDenied);
    let config = client_config(&format!("http://127.0.0.1:{port}"));
    let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect("the emitter client configuration is valid");
    let host = fixture.ingestor_host();
    let mut ingestor = open_ingestor(&config, &host).await;

    let emitter_report = look_up(&client)
        .await
        .expect_err("the service denies the lookup");
    let ingestor_report = verify_ingestor(&mut ingestor, &host)
        .await
        .expect("an ingestor that has not resolved its queue looks it up")
        .expect_err("the service denies the lookup");

    for report in [&emitter_report, &ingestor_report] {
        assert_eq!(
            report.current_context(),
            &EntityVerificationError::Refused {
                kind: SQS_QUEUE,
                name: QUEUE.to_string(),
            }
        );
        assert_eq!(
            report.current_context().outcome(),
            ConnectorOutcome::Misconfiguration
        );
        assert_eq!(
            EntityVerificationError::description(report).as_deref(),
            Some(
                "access to SQS queue 'orders' was refused: SQS GetQueueUrl failed: the queue \
                 service answered AccessDenied"
            )
        );
        assert_eq!(
            report
                .downcast_ref::<ExternalErrorCode>()
                .map(ExternalErrorCode::as_str),
            Some("AccessDenied")
        );
    }
    assert!(
        ingestor.needs_resume(),
        "a refused lookup leaves the ingestor to look its queue up again"
    );
    let requests = service.await.expect("the stand-in does not panic");
    assert_eq!(requests.len(), 2);
}

#[nervix_primitives::test]
async fn a_lookup_answered_without_a_url_decides_nothing_about_the_queue() {
    let fixture = Fixture::start().await;
    let (listener, port) = loopback().await;
    let service = stand_in(listener, 1, QueueAnswer::NoUrl);
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .expect("the emitter client configuration is valid");

    let report = look_up(&client)
        .await
        .expect_err("an answer without a URL resolves nothing");

    assert_eq!(report.current_context(), &undecided());
    let missing = report
        .downcast_ref::<MissingSqsQueueUrl>()
        .verified("the answer without a URL stays the typed cause");
    assert_eq!(missing.to_string(), "SQS queue 'orders' has no URL");
    assert_eq!(
        EntityVerificationError::description(&report).as_deref(),
        Some("could not verify SQS queue 'orders': SQS queue 'orders' has no URL")
    );
    service.await.expect("the stand-in does not panic");
}

/// A CA file Smithy's TLS context cannot take as a trust store, and what the client configuration
/// reports for it.
struct UntrustableCaFile {
    case: &'static str,
    content: &'static str,
    /// What of the content must appear in no report.
    withheld: &'static str,
    /// How the file is damaged, or none for one whose certificate only the root store refuses.
    damage: Option<PemDamage>,
}

const UNTRUSTABLE_CA_FILES: [UntrustableCaFile; 5] = [
    UntrustableCaFile {
        case: "a certificate section that is not base64",
        content: "-----BEGIN CERTIFICATE-----\n!this is not base64!\n-----END CERTIFICATE-----\n",
        withheld: "!this is not base64!",
        damage: Some(PemDamage::InvalidBase64),
    },
    UntrustableCaFile {
        case: "base64 that is not a certificate",
        content: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        withheld: "AAAA",
        damage: None,
    },
    UntrustableCaFile {
        case: "a malformed certificate header",
        content: "-----BEGIN CERTIFICATE private-header\n",
        withheld: "private-header",
        damage: Some(PemDamage::MalformedSectionStart),
    },
    UntrustableCaFile {
        case: "a certificate section without an end marker",
        content: "-----BEGIN PRIVATE-MARKER-----\nAAAA\n",
        withheld: "PRIVATE-MARKER",
        damage: Some(PemDamage::SectionWithoutEnd),
    },
    UntrustableCaFile {
        case: "no certificate",
        content: "no certificate is written here\n",
        withheld: "no certificate is written here",
        damage: Some(PemDamage::NoCertificate),
    },
];

/// A client of `endpoint` that trusts the CA file holding `content` alone, with the directory
/// that keeps the file.
fn client_config_trusting(endpoint: &str, content: &str) -> (Vec<ClientConfigEntry>, TempDir) {
    let directory = tempfile::tempdir().expect("a temporary directory can be created");
    let ca_file = directory.path().join("ca.pem");
    std::fs::write(&ca_file, content).expect("the CA file can be written");
    let mut config = client_config(endpoint);
    config.push(ClientConfigEntry {
        key: "tls_ca_file".to_string(),
        value: ca_file.display().to_string(),
    });
    (config, directory)
}

#[nervix_primitives::test]
async fn a_ca_file_smithy_cannot_trust_fails_the_client_configuration_of_both_directions() {
    let fixture = Fixture::start().await;
    let endpoint = RefusedEndpoint::reserve();
    let address = format!("https://127.0.0.1:{}", endpoint.port());
    for file in UNTRUSTABLE_CA_FILES {
        let case = file.case;
        let (config, _directory) = client_config_trusting(&address, file.content);

        let emitter = SqsQueueEmitter::client_from_config(&config, fixture.dns()).await;
        let report = match emitter {
            Ok(client) => {
                // A request builds the connector, and with it the trust store.
                let lookup = look_up(&client).await;
                panic!("a CA file with {case} configured an emitter, whose lookup gave {lookup:?}");
            }
            Err(report) => report,
        };
        assert_eq!(
            report.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: SQS.keyword()
            },
            "{case}"
        );
        file.assert_refused_by(&report);

        let host = fixture.ingestor_host();
        let opened = SqsQueueIngestor::open(ingestor_plan(&config), &host, 0).await;
        let report = match opened {
            Ok(mut ingestor) => {
                let verified = verify_ingestor(&mut ingestor, &host).await;
                panic!(
                    "a CA file with {case} configured an ingestor, whose lookup gave {verified:?}"
                );
            }
            Err(report) => report,
        };
        assert!(
            report.downcast_ref::<SqsQueueIngestorError>()
                == Some(&SqsQueueIngestorError::ClientConfig),
            "{case}: {report:?}"
        );
        file.assert_refused_by(&report);
    }
}

impl UntrustableCaFile {
    /// `report` names `tls_ca_file` as the key the client cannot use, above the damage of the file
    /// or the root store's refusal of its certificate, and shows nothing the file holds.
    fn assert_refused_by<C>(&self, report: &error_stack::Report<C>) {
        let case = self.case;
        assert_eq!(
            report
                .downcast_ref::<InvalidSqsClientKey>()
                .map(|invalid| invalid.key),
            Some("tls_ca_file"),
            "{case}: {report:?}"
        );
        let reported = match report.downcast_ref::<ClientConfigError>() {
            Some(ClientConfigError::DamagedTlsFile { damage, .. }) => Some(*damage),
            _ => None,
        };
        assert_eq!(reported, self.damage, "{case}: {report:?}");
        let refused = report.downcast_ref::<TlsClientConfigError>();
        match self.damage {
            Some(_) => assert!(
                matches!(refused, Some(TlsClientConfigError::ParseCaCertificate)),
                "{case}: {report:?}"
            ),
            None => {
                assert!(
                    matches!(refused, Some(TlsClientConfigError::AddCaCertificate { .. })),
                    "{case}: {report:?}"
                );
                assert!(report.downcast_ref::<rustls::Error>().is_some());
            }
        }
        let numbers = format!("{:?}", self.withheld.as_bytes());
        let numbers = numbers.trim_matches(['[', ']']);
        for shown in [format!("{report:#}"), format!("{report:?}")] {
            assert!(!shown.contains(self.withheld), "{case}: {shown}");
            assert!(!shown.contains(numbers), "{case}: {shown}");
        }
    }
}

/// A CA file a copy mistake damaged is named with its damage, and the failure shows nothing it
/// holds, which is a private key when an operator names the wrong file.
#[nervix_primitives::test]
async fn a_damaged_ca_file_is_named_with_its_damage_and_never_shown() {
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let (config, _directory) =
            client_config_trusting("https://127.0.0.1:9325", &damaged.content());
        let ca_file = config
            .iter()
            .find(|entry| entry.key == "tls_ca_file")
            .map(|entry| entry.value.clone())
            .assured("the client names its CA file");

        let Err(report) = SqsQueueEmitter::client_from_config(&config, fixture.dns()).await else {
            panic!("{damaged:?}: a damaged CA file configured an emitter");
        };

        damaged.assert_withheld_by(&report);
        let named = format!("TLS CA certificate '{ca_file}' {}", damaged.damage());
        let shown = format!("{report:#}");
        assert!(shown.ends_with(&named), "{shown} does not end with {named}");
    }
}

/// How long a check waits for a request that a deadline must end. Generous, because the deadline
/// ends it much sooner.
pub(crate) const GENEROUS_BUDGET: Duration = Duration::from_secs(30);

/// A service on `listener` that accepts every connection, reads nothing and never answers, and
/// hands each connection it accepted to `accepted`, which keeps it open.
pub(crate) fn silent_service(
    listener: TcpListener,
    accepted: nervix_primitives::sync::mpsc::Sender<TcpStream>,
) -> JoinHandle<()> {
    nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            if accepted.send(stream).await.is_err() {
                return;
            }
        }
    })
}

#[nervix_primitives::test]
async fn a_queue_lookup_the_service_never_answers_ends_within_timeout_ms_after_one_attempt() {
    let fixture = Fixture::start().await;
    let budget = Duration::from_millis(300);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let (accepted, mut connections) = nervix_primitives::sync::mpsc::channel(8);
    let _service = silent_service(listener, accepted);
    let mut config = client_config(&format!("http://127.0.0.1:{port}"));
    config.push(ClientConfigEntry {
        key: "timeout_ms".to_string(),
        value: budget.as_millis().to_string(),
    });

    let host = fixture.ingestor_host();
    let mut ingestor = open_ingestor(&config, &host).await;
    let verified =
        nervix_primitives::time::timeout(GENEROUS_BUDGET, verify_ingestor(&mut ingestor, &host))
            .await
            .expect("a lookup the service never answers ends within the client's timeout_ms")
            .expect("an ingestor that has not resolved its queue looks it up");
    let report = verified.expect_err("a service that never answers returns no queue URL");
    assert_eq!(report.current_context(), &undecided());
    let elapsed = report.downcast_ref::<DeadlineElapsed>().copied();
    assert_eq!(
        elapsed.map(|elapsed| (elapsed.operation, elapsed.key, elapsed.bound)),
        Some(("the SQS queue lookup", &ClientConfigKey::TIMEOUT, budget)),
        "the lookup ran out of the client's timeout_ms: {report:?}"
    );
    assert_eq!(
        format!(
            "{}",
            report
                .downcast_ref::<DeadlineElapsed>()
                .expect("checked above")
        ),
        "the SQS queue lookup did not finish within timeout_ms 300ms"
    );
    let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect("the emitter client configuration is valid");
    let looked_up = nervix_primitives::time::timeout(GENEROUS_BUDGET, look_up(&client))
        .await
        .expect("a lookup the service never answers ends within the client's timeout_ms");
    let report = looked_up.expect_err("a service that never answers returns no queue URL");
    assert_eq!(report.current_context(), &undecided());
    assert_eq!(
        report
            .downcast_ref::<DeadlineElapsed>()
            .map(|elapsed| (elapsed.operation, elapsed.bound)),
        Some(("the SQS queue lookup", budget)),
        "{report:?}"
    );

    // The SDK made each lookup once: the host's RETRY POLICY owns every retry.
    let mut accepted = Vec::new();
    while let Ok(connection) = connections.try_recv() {
        accepted.push(connection);
    }
    assert_eq!(
        accepted.len(),
        2,
        "one connection for each side's single attempt"
    );
}

#[nervix_primitives::test]
async fn a_session_token_is_sent_with_the_requests_of_both_directions() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let service = stand_in(listener, 2, QueueAnswer::Url);
    let mut config = client_config(&format!("http://127.0.0.1:{port}"));
    config.push(ClientConfigEntry {
        key: "session_token".to_string(),
        value: "nervix-session-token".to_string(),
    });

    let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect("a client with a session token is valid");
    look_up(&client)
        .await
        .expect("the stand-in returns the queue URL");
    let host = fixture.ingestor_host();
    let mut ingestor = open_ingestor(&config, &host).await;
    verify_ingestor(&mut ingestor, &host)
        .await
        .expect("an ingestor that has not resolved its queue looks it up")
        .expect("the stand-in returns the queue URL to the ingestor too");

    let requests = service.await.expect("the stand-in does not panic");
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert!(
            request
                .to_ascii_lowercase()
                .contains("\r\nx-amz-security-token: nervix-session-token\r\n"),
            "the request carries the temporary credentials' token: {request}"
        );
        assert!(
            signed_headers(&request).contains(&"x-amz-security-token".to_string()),
            "the signature covers the token: {request}"
        );
    }
}

#[nervix_primitives::test]
async fn a_client_must_name_its_region_and_credentials_in_both_directions() {
    let fixture = Fixture::start().await;
    for missing in ["region", "access_key_id", "secret_access_key"] {
        let mut config = client_config("http://127.0.0.1:9324");
        config.retain(|entry| entry.key != missing);

        let emitter = SqsQueueEmitter::client_from_config(&config, fixture.dns()).await;
        let Err(report) = emitter else {
            panic!("an emitter client without {missing} was configured");
        };
        assert_eq!(
            report.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: SQS.keyword()
            },
            "{missing}"
        );
        let opened =
            SqsQueueIngestor::open(ingestor_plan(&config), &fixture.ingestor_host(), 0).await;
        let Err(report) = opened else {
            panic!("an ingestor client without {missing} was configured");
        };
        assert!(
            report.downcast_ref::<SqsQueueIngestorError>()
                == Some(&SqsQueueIngestorError::ClientConfig),
            "{missing}: {report:?}"
        );
    }
}

/// A CA certificate rustls takes as a trust anchor, in PEM.
pub(crate) fn ca_certificate_pem() -> String {
    let key = rcgen::KeyPair::generate().expect("a CA key generates");
    let mut params = rcgen::CertificateParams::new(Vec::new()).expect("an empty SAN list is valid");
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "nervix sqs test ca");
    params
        .self_signed(&key)
        .expect("a CA certificate generates")
        .pem()
}

#[nervix_primitives::test]
async fn a_ca_file_holding_a_certificate_configures_both_directions() {
    let fixture = Fixture::start().await;
    let (config, _directory) =
        client_config_trusting("https://sqs.nervix.test:9325", &ca_certificate_pem());

    SqsQueueEmitter::client_from_config(&config, fixture.dns())
        .await
        .expect("an emitter trusting a CA certificate is configured");
    SqsQueueIngestor::open(ingestor_plan(&config), &fixture.ingestor_host(), 0)
        .await
        .expect("an ingestor trusting a CA certificate is configured");
}

#[nervix_primitives::test]
async fn an_ingestor_opened_on_a_node_without_its_resolver_names_the_resolver() {
    let cases = [
        (client_config("http://127.0.0.1:9324"), "a valid client"),
        // Entries that name no endpoint are a configuration failure of their own: the node's
        // missing resolver is reported before anything the configuration says.
        (Vec::new(), "a client that names no endpoint"),
    ];
    for (config, case) in cases {
        let host = FakeIngestorHost::default().host();
        let opened = SqsQueueIngestor::open(ingestor_plan(&config), &host, 0).await;
        let Err(report) = opened else {
            panic!("{case} opened on a node without its resolver");
        };

        assert_eq!(
            report.current_context(),
            &IngestorError::Open {
                connector: SQS.keyword()
            },
            "{case}"
        );
        assert_eq!(
            report.downcast_ref::<SqsQueueIngestorError>(),
            Some(&SqsQueueIngestorError::NodeResolverUnavailable),
            "{case}"
        );
        assert_eq!(
            report.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::DnsNotInstalled),
            "{case}"
        );
    }
}

#[nervix_primitives::test]
async fn a_receive_extends_only_its_operation_timeouts_by_its_long_poll() {
    let fixture = Fixture::start().await;
    let mut config = client_config("http://127.0.0.1:9324");
    config.push(ClientConfigEntry {
        key: "timeout_ms".to_string(),
        value: "250".to_string(),
    });
    let client = SqsClientConfig::parse(&config)
        .expect("the client configuration is valid")
        .client(fixture.dns())
        .await;
    let own = client
        .sdk()
        .config()
        .timeout_config()
        .cloned()
        .expect("the client is built with its timeouts");
    assert_eq!(own.operation_timeout(), Some(Duration::from_millis(250)));
    assert_eq!(
        own.operation_attempt_timeout(),
        Some(Duration::from_millis(250))
    );
    assert!(
        own.connect_timeout().is_some(),
        "the SDK's connect timeout bounds every connection"
    );
    assert_eq!(
        client
            .sdk()
            .config()
            .retry_config()
            .map(|retry| retry.max_attempts()),
        Some(1),
        "the SDK makes each request once"
    );

    let receive = client.receive_override(Duration::from_secs(1)).build();
    let receive = receive
        .timeout_config()
        .expect("a client with timeout_ms overrides a receive's timeouts");
    assert_eq!(
        receive.operation_timeout(),
        Some(Duration::from_millis(1250))
    );
    assert_eq!(
        receive.operation_attempt_timeout(),
        Some(Duration::from_millis(1250))
    );
    assert_eq!(receive.connect_timeout(), own.connect_timeout());

    let unbounded = SqsClientConfig::parse(&client_config("http://127.0.0.1:9324"))
        .expect("the client configuration is valid")
        .client(fixture.dns())
        .await;
    assert!(
        unbounded
            .receive_override(Duration::from_secs(1))
            .build()
            .timeout_config()
            .is_none(),
        "a client without timeout_ms overrides nothing"
    );
}

#[nervix_primitives::test]
async fn a_send_the_service_never_answers_ends_within_timeout_ms_in_both_modes() {
    let fixture = Fixture::start().await;
    let budget = Duration::from_millis(300);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let port = listener
        .local_addr()
        .expect("a bound listener has an address")
        .port();
    let (accepted, _connections) = nervix_primitives::sync::mpsc::channel(8);
    let _service = silent_service(listener, accepted);
    let mut config = client_config(&format!("http://127.0.0.1:{port}"));
    config.push(ClientConfigEntry {
        key: "timeout_ms".to_string(),
        value: budget.as_millis().to_string(),
    });
    for (send, request, message) in [
        (
            nervix_models::SqsSend::Single,
            "an SQS send",
            "SQS SendMessage failed: an SQS send did not finish within timeout_ms 300ms",
        ),
        (
            nervix_models::SqsSend::Batch,
            "an SQS batch send",
            "SQS SendMessageBatch failed: an SQS batch send did not finish within timeout_ms 300ms",
        ),
    ] {
        let client = SqsQueueEmitter::client_from_config(&config, fixture.dns())
            .await
            .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);
        let record = EmitterRecord::new(
            EmitterRecordId::new(0),
            None,
            b"{\"user_id\":42}".to_vec(),
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        );

        let outcome =
            nervix_primitives::time::timeout(GENEROUS_BUDGET, connector.publish(vec![record]))
                .await
                .expect("a send the service never answers ends within the client's timeout_ms")
                .into_parts();

        assert!(outcome.delivered.is_empty(), "{send:?}");
        assert!(outcome.rejected.is_empty(), "{send:?}");
        let failure = outcome
            .infrastructure_error
            .expect("a send the service never answers fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SQS.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<DeadlineElapsed>().map(|elapsed| (
                elapsed.operation,
                elapsed.key,
                elapsed.bound
            )),
            Some((request, &ClientConfigKey::TIMEOUT, budget)),
            "{send:?}: {failure:?}"
        );
        assert_eq!(message_of(&failure), Some(message), "{send:?}");
    }
}

#[nervix_primitives::test]
async fn a_message_the_service_refuses_is_rejected_alike_under_send_single_and_send_batch() {
    let fixture = Fixture::start().await;
    for (send, answer, target) in [
        (
            SqsSend::Single,
            QueueAnswer::RefusedMessage,
            "x-amz-target: amazonsqs.sendmessage\r\n",
        ),
        (
            SqsSend::Batch,
            QueueAnswer::RefusedEntry,
            "x-amz-target: amazonsqs.sendmessagebatch\r\n",
        ),
    ] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 1, answer);
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert!(outcome.delivered.is_empty(), "{send:?}");
        assert!(
            outcome.infrastructure_error.is_none(),
            "{send:?}: a refused message fails no request: {:?}",
            outcome.infrastructure_error
        );
        let [rejected] = outcome.rejected.as_slice() else {
            panic!("{send:?}: the refused message is rejected");
        };
        assert_eq!(rejected.id, EmitterRecordId::new(0));
        assert_eq!(
            rejected.error.class,
            RejectedErrorClass::Refused,
            "{send:?}"
        );
        assert_eq!(
            rejected.error.external_code,
            ExternalErrorCode::new("InvalidParameterValue"),
            "{send:?}"
        );
        assert_eq!(
            rejected.error.message,
            "the queue service refused the message with InvalidParameterValue",
            "{send:?}: both request shapes word the rejection alike"
        );
        assert!(!rejected.error.message.contains(REPEATED_PAYLOAD));
        assert!(!connector.needs_resume(), "{send:?}");
        let requests = service.await.expect("the stand-in does not panic");
        assert!(
            requests[0].to_ascii_lowercase().contains(target),
            "{send:?}: {}",
            requests[0]
        );
    }
}

#[nervix_primitives::test]
async fn a_message_the_service_takes_is_delivered_under_send_single_and_send_batch() {
    let fixture = Fixture::start().await;
    for (send, answer) in [
        (SqsSend::Single, QueueAnswer::Sent),
        (SqsSend::Batch, QueueAnswer::SentEntry),
    ] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 1, answer);
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)], "{send:?}");
        assert!(outcome.rejected.is_empty(), "{send:?}");
        assert!(
            outcome.infrastructure_error.is_none(),
            "{send:?}: {:?}",
            outcome.infrastructure_error
        );
        service.await.expect("the stand-in does not panic");
    }
}

#[nervix_primitives::test]
async fn a_batch_key_refusal_leaves_only_the_unaccepted_entry_for_retry() {
    let fixture = Fixture::start().await;
    let (listener, port) = loopback().await;
    let service = stand_in(listener, 1, QueueAnswer::BatchKeyAccessDenied);
    let client = SqsQueueEmitter::client_from_config(
        &client_config(&format!("http://127.0.0.1:{port}")),
        fixture.dns(),
    )
    .await
    .assured("the fixture supplies each required SQS client key with a valid value");
    let mut connector = emitter_of(client, port, SqsSend::Batch);
    let outcome = connector
        .publish(vec![the_record(), record_with_id(1)])
        .await
        .into_parts();

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    assert!(outcome.rejected.is_empty());
    let Some(failure) = outcome.infrastructure_error else {
        panic!("the key refusal should leave the second entry unresolved");
    };
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: SQS.keyword()
        }
    );
    assert_eq!(
        failure
            .downcast_ref::<ExternalErrorCode>()
            .map(ExternalErrorCode::as_str),
        Some("KMS.AccessDeniedException")
    );
    service
        .await
        .assured("the fixture serves one completed request");
}

/// A send the service holds back for now, or whose one entry it fails on its own side, fails the
/// publish for the host to retry, keeping the code the service answered with, and the emitter
/// keeps the queue's URL.
#[nervix_primitives::test]
async fn a_send_the_service_holds_back_fails_the_publish_for_a_retry_in_both_modes() {
    let fixture = Fixture::start().await;
    for (send, answer, code) in [
        (SqsSend::Single, QueueAnswer::Throttled, "RequestThrottled"),
        (SqsSend::Batch, QueueAnswer::Throttled, "RequestThrottled"),
        (
            SqsSend::Batch,
            QueueAnswer::EntryFailedByService,
            "InternalError",
        ),
    ] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 1, answer);
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert!(outcome.delivered.is_empty(), "{send:?} {answer:?}");
        assert!(outcome.rejected.is_empty(), "{send:?} {answer:?}");
        let failure = outcome
            .infrastructure_error
            .expect("a send the service holds back fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SQS.keyword()
            },
            "{send:?} {answer:?}"
        );
        assert_eq!(
            failure
                .downcast_ref::<ExternalErrorCode>()
                .map(ExternalErrorCode::as_str),
            Some(code),
            "{send:?} {answer:?}"
        );
        assert!(
            !connector.needs_resume(),
            "{send:?} {answer:?}: the emitter keeps the queue's URL"
        );
        service.await.expect("the stand-in does not panic");
    }
}

#[nervix_primitives::test]
async fn a_send_the_service_denies_fails_the_publish_as_misconfigured_in_both_modes() {
    let fixture = Fixture::start().await;
    for (send, request) in [
        (SqsSend::Single, "SQS SendMessage failed"),
        (SqsSend::Batch, "SQS SendMessageBatch failed"),
    ] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 1, QueueAnswer::AccessDenied);
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert!(outcome.delivered.is_empty(), "{send:?}");
        assert!(outcome.rejected.is_empty(), "{send:?}");
        let failure = outcome
            .infrastructure_error
            .expect("a denied send fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: SQS.keyword()
            },
            "{send:?}"
        );
        assert_eq!(
            message_of(&failure),
            Some(format!("{request}: the queue service answered AccessDenied").as_str())
        );
        assert_eq!(
            failure
                .downcast_ref::<ExternalErrorCode>()
                .map(ExternalErrorCode::as_str),
            Some("AccessDenied"),
            "{send:?}"
        );
        assert!(
            !connector.needs_resume(),
            "{send:?}: a denied send keeps the queue's URL"
        );
        service.await.expect("the stand-in does not panic");
    }
}

#[nervix_primitives::test]
async fn a_send_to_a_queue_the_service_does_not_have_leaves_the_emitter_to_look_it_up_again() {
    let fixture = Fixture::start().await;
    for send in [SqsSend::Single, SqsSend::Batch] {
        let (listener, port) = loopback().await;
        let service = stand_in(listener, 1, QueueAnswer::DoesNotExistByType);
        let client = SqsQueueEmitter::client_from_config(
            &client_config(&format!("http://127.0.0.1:{port}")),
            fixture.dns(),
        )
        .await
        .expect("the emitter client configuration is valid");
        let mut connector = emitter_of(client, port, send);

        let outcome = connector.publish(vec![the_record()]).await.into_parts();

        assert!(outcome.delivered.is_empty(), "{send:?}");
        assert!(outcome.rejected.is_empty(), "{send:?}");
        let failure = outcome
            .infrastructure_error
            .expect("a send to a missing queue fails the publish");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: SQS.keyword()
            },
            "{send:?}"
        );
        assert_eq!(
            failure
                .downcast_ref::<ExternalErrorCode>()
                .map(ExternalErrorCode::as_str),
            Some("QueueDoesNotExist"),
            "{send:?}"
        );
        assert!(
            connector.needs_resume(),
            "{send:?}: the emitter looks its queue up again before it sends anything more"
        );
        service.await.expect("the stand-in does not panic");
    }
}
