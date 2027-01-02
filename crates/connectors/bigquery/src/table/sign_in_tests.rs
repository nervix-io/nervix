//! Outside the layer order: the emitter of a client that signs in as a service account, over
//! scripted answers of Google's sign-in services and of BigQuery.

use std::time::Duration;

use arrow_array::{Float64Array, RecordBatch, StringArray};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::{
    cloud::bigquery::storage::v1::{
        AppendRowsRequest, AppendRowsResponse, ProtoRows, ProtoSchema,
        append_rows_request::{ProtoData, Rows},
        append_rows_response::{AppendResult, Response as AppendResponse},
    },
    rpc::Status as RpcStatus,
};
use hyper::{Method, StatusCode};
use nervix_connector::{BackoffHint, HostServiceError, MappedEmitterCarrier, RowWriteOutcomeParts};
use nervix_connector_fake::FakeEmitterHost;
use nervix_models::{SignInOutcome, SignInStep};
use nervix_primitives::{
    sync::{Arc, oneshot},
    task::yield_now,
    time::timeout,
};
use nervix_test_environment::{
    DependencyEnvironment,
    bigquery::{
        PROJECT,
        peer::{Peer, ReplyTime, RestBody, RestStep, WriteReply, WriteStep},
    },
};
use reqwest::header::HeaderValue;
use serde_json::json;
use tonic::{Code, Status};

use super::{
    tests::{config_for_peer, readings_schema, readings_table_json},
    *,
};
use crate::{
    config::SignInSettings,
    sign_in::{
        BigQuerySignIn,
        scripted::{ACCOUNT, Expected, Reply, ScriptedServices, account, from_now, timeout_of},
    },
};

const TABLE: &str = "Readings";
const WRITER: SignInStep = SignInStep::ServiceAccount;

/// What the scripted BigQuery expects in the requests of each token.
const FIRST: &str = "Bearer account-1";
const SECOND: &str = "Bearer account-2";
const THIRD: &str = "Bearer account-3";

/// How long a token lasts that is due for renewal from the start, so that only the request it was
/// granted for uses it.
const ALREADY_DUE: Duration = Duration::from_secs(120);
const FULL_HOUR: Duration = Duration::from_secs(3600);

/// Both answers of one sign-in, which grants the account's token number `number`.
fn sign_in(number: u32, lasts: Duration) -> [Expected; 2] {
    let expires = from_now(lasts);
    [
        Expected::machine_token(&format!("machine-{number}"), 3599),
        Expected::account_token(&format!("account-{number}"), expires),
    ]
}

/// The rows every test of this module writes, one per write, and the requests that carry them.
struct Readings {
    batch: RecordBatch,
    compiled: CompiledTableSchema,
}

impl Readings {
    fn new() -> Self {
        let schema = readings_schema();
        let metadata = serde_json::from_value(readings_table_json(TABLE)).expect("table metadata");
        let columns = ["device_id".to_owned(), "temperature".to_owned()];
        let compiled = CompiledTableSchema::compile(&metadata, &columns, &schema)
            .expect("the table holds the mapped columns");
        let batch = RecordBatch::try_new(
            schema,
            vec![
                StdArc::new(StringArray::from(vec!["therm-0", "therm-1", "therm-2"])),
                StdArc::new(Float64Array::from(vec![20.0, 21.0, 22.0])),
            ],
        )
        .expect("the columns fit their schema");
        Self { batch, compiled }
    }

    /// The append of row `row`. The first append of a stream also describes the rows.
    fn append(&self, row: usize, first_of_its_stream: bool) -> AppendRowsRequest {
        let encoded = encode_row(&self.batch, row, &self.compiled).expect("the row encodes");
        let writer_schema = first_of_its_stream.then(|| ProtoSchema {
            proto_descriptor: Some(self.compiled.descriptor.clone()),
        });
        AppendRowsRequest {
            write_stream: format!(
                "projects/{PROJECT}/datasets/lab/tables/{TABLE}/streams/_default"
            ),
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema,
                rows: Some(ProtoRows {
                    serialized_rows: vec![encoded],
                }),
            })),
            ..AppendRowsRequest::default()
        }
    }
}

/// A look at the table with `authorization`, which BigQuery answers with `status`.
fn table_check(authorization: &'static str, status: StatusCode) -> RestStep {
    let response = if status.is_success() {
        readings_table_json(TABLE)
    } else {
        json!({"error": {"code": status.as_u16(), "status": "UNAUTHENTICATED"}})
    };
    RestStep {
        method: Method::GET,
        target: format!("/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{TABLE}"),
        authorization: Some(authorization),
        request_body: None,
        received: None,
        timing: ReplyTime::Now,
        status,
        response: RestBody::Json(response),
    }
}

fn append_step(
    authorization: &'static str,
    request: AppendRowsRequest,
    reply: WriteReply,
) -> WriteStep {
    WriteStep {
        authorization: Some(authorization),
        request,
        received: None,
        timing: ReplyTime::Now,
        reply,
    }
}

fn confirmation() -> WriteReply {
    WriteReply::Message(confirmed())
}

fn confirmed() -> AppendRowsResponse {
    AppendRowsResponse {
        response: Some(AppendResponse::AppendResult(AppendResult { offset: None })),
        ..AppendRowsResponse::default()
    }
}

/// An emitter on a node whose client signs in as the tests' account, with everything it talks to.
struct Writer {
    emitter: BigQueryTableEmitter,
    host: FakeEmitterHost,
    services: StdArc<ScriptedServices>,
    peer: Peer,
    readings: Readings,
    _files: tempfile::TempDir,
}

impl Writer {
    /// Opens the emitter, which has asked neither Google nor BigQuery anything by then.
    async fn open(
        sign_ins: impl IntoIterator<Item = Expected>,
        rest: Vec<RestStep>,
        appends: Vec<WriteStep>,
        timeout_ms: u64,
    ) -> Self {
        let mut environment = DependencyEnvironment::from_environment("bq-sign-in".to_owned());
        let peer = environment
            .start_bigquery_peer(rest, appends)
            .await
            .expect("the scripted BigQuery starts");
        let files = tempfile::tempdir().expect("a directory for the client's files");
        let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
        let mut config = config_for_peer(files.path(), &origin, peer.authority());
        for entry in &mut config {
            if entry.key == "timeout_ms" {
                entry.value = timeout_ms.to_string();
            }
        }
        // Only Google's own addresses may receive a service account's token, so no client can name
        // this peer beside one. The test puts the sign-in into the settings of a client that may.
        let mut settings = BigQuerySettings::parse(&config).expect("the client is valid");
        settings.sign_in = SignInSettings::WorkloadServiceAccount(account());
        let services = ScriptedServices::expecting(sign_ins);
        let asked: StdArc<ScriptedServices> = StdArc::clone(&services);
        let shared = BigQuerySignIn::through(account(), asked, timeout_of(timeout_ms));
        let lease = PooledClientLease::without_pool(Arc::new(shared), ());
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the system's resolver loads");
        let host = FakeEmitterHost::on(nervix_execution::Executor::default()).with_dns(dns);
        let emitter =
            BigQueryTableEmitter::open_with(settings, plan_for(config), host.leasing(lease))
                .await
                .expect("the emitter opens");
        assert!(services.received().is_empty());
        Self {
            emitter,
            host,
            services,
            peer,
            readings: Readings::new(),
            _files: files,
        }
    }

    async fn verify(&mut self) -> Result<(), Report<EntityVerificationError>> {
        self.emitter
            .verify_entity()
            .expect("the emitter checks its table")
            .await
    }

    /// Writes each row on its own, under the key its write has on every attempt.
    async fn publish(&mut self, writes: &[(EmitterRowWriteKey, usize)]) -> RowWriteOutcomeParts {
        let columns = ["device_id".to_owned(), "temperature".to_owned()];
        let mut handed_over = Vec::new();
        for (index, (key, row)) in writes.iter().enumerate() {
            handed_over.push(EmitterRowWrite {
                id: EmitterRecordId::new(index),
                key: *key,
                rows: MappedEmitterRows {
                    target_columns: &columns,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &self.readings.batch,
                        selected_rows: std::slice::from_ref(row),
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            });
        }
        self.emitter.publish(handed_over).await.into_parts()
    }

    /// Writes one row as a new write, which BigQuery confirms.
    async fn deliver(&mut self, row: usize) {
        let parts = self.publish(&[(EmitterRowWriteKey::issue(), row)]).await;
        if let Some(error) = parts.infrastructure_error {
            panic!("row {row} was not delivered: {error:?}");
        }
        assert!(matches!(parts.answers[0].answer, RowWriteAnswer::Delivered));
    }

    /// Waits until BigQuery has ended the stream that the last append left open.
    async fn until_stream_ends(&self) {
        timeout(
            Duration::from_secs(30),
            self.emitter.transport.until_stream_ends(),
        )
        .await
        .expect("BigQuery ends the stream");
    }

    /// Ends the test: every request its scripts expect arrived.
    async fn close(self) {
        assert_eq!(self.services.outstanding(), 0);
        self.peer.close().await.expect("BigQuery got every request");
    }
}

fn plan_for(config: Vec<ClientConfigEntry>) -> BigQueryTableEmitterConfig {
    BigQueryTableEmitterConfig {
        config,
        table: BigQueryTableName::parse(TABLE).expect("a valid table name"),
        target_columns: vec!["device_id".into(), "temperature".into()],
        mapped_schema: readings_schema(),
        batch: EmitterBatchPolicy {
            max_messages: 10_u32.try_into().expect("a valid limit"),
            max_size: "1MiB".parse().expect("a valid size"),
        },
    }
}

/// Why one attempt failed, as the operator reads it.
fn reason(parts: &RowWriteOutcomeParts) -> String {
    let error = parts
        .infrastructure_error
        .as_ref()
        .expect("the attempt failed");
    EntityVerificationError::description(error).unwrap_or_else(|| format!("{error:#}"))
}

#[nervix_primitives::test]
async fn a_token_that_is_due_ends_its_stream_between_two_appends() {
    let readings = Readings::new();
    let mut writer = Writer::open(
        sign_in(1, ALREADY_DUE)
            .into_iter()
            .chain(sign_in(2, ALREADY_DUE))
            .chain(sign_in(3, FULL_HOUR)),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            append_step(SECOND, readings.append(0, true), confirmation()),
            append_step(THIRD, readings.append(1, true), confirmation()),
            // The token lasts, so the stream goes on and is not described again.
            append_step(THIRD, readings.append(2, false), confirmation()),
        ],
        5_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    for row in 0..3 {
        writer.deliver(row).await;
    }
    let recorded = writer.host.observations().sign_ins;
    assert_eq!(recorded.len(), 6);
    assert!(
        recorded
            .iter()
            .all(|(_, outcome)| *outcome == SignInOutcome::Succeeded)
    );
    writer.close().await;
}

#[nervix_primitives::test]
async fn a_token_bigquery_refuses_at_the_table_check_is_replaced_for_the_next_one() {
    let readings = Readings::new();
    let mut writer = Writer::open(
        sign_in(1, FULL_HOUR)
            .into_iter()
            .chain(sign_in(2, FULL_HOUR)),
        vec![
            table_check(FIRST, StatusCode::UNAUTHORIZED),
            table_check(SECOND, StatusCode::OK),
        ],
        vec![append_step(
            SECOND,
            readings.append(0, true),
            confirmation(),
        )],
        5_000,
    )
    .await;
    let refused = writer
        .verify()
        .await
        .expect_err("BigQuery refuses the token");
    assert_eq!(
        refused.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
    writer.verify().await.expect("the next token serves");
    writer.deliver(0).await;
    writer.close().await;
}

#[nervix_primitives::test]
async fn a_token_bigquery_refuses_at_an_append_is_replaced_for_the_next_attempt() {
    let in_stream = WriteReply::Message(AppendRowsResponse {
        response: Some(AppendResponse::Error(RpcStatus {
            code: i32::from(Code::Unauthenticated),
            ..RpcStatus::default()
        })),
        ..AppendRowsResponse::default()
    });
    let as_status = WriteReply::Failure(Status::unauthenticated("the token was revoked"));
    for refusal in [in_stream, as_status] {
        let readings = Readings::new();
        let mut writer = Writer::open(
            sign_in(1, FULL_HOUR)
                .into_iter()
                .chain(sign_in(2, FULL_HOUR)),
            vec![table_check(FIRST, StatusCode::OK)],
            vec![
                append_step(FIRST, readings.append(0, true), confirmation()),
                append_step(FIRST, readings.append(1, false), refusal),
                append_step(SECOND, readings.append(1, true), confirmation()),
            ],
            5_000,
        )
        .await;
        writer.verify().await.expect("the table fits");
        writer.deliver(0).await;

        let key = EmitterRowWriteKey::issue();
        let refused = writer.publish(&[(key, 1)]).await;
        assert!(matches!(
            refused.answers[0].answer,
            RowWriteAnswer::NotWritten
        ));
        assert!(reason(&refused).contains("UNAUTHENTICATED"));
        let retried = writer.publish(&[(key, 1)]).await;
        assert!(retried.infrastructure_error.is_none());
        assert!(matches!(
            retried.answers[0].answer,
            RowWriteAnswer::Delivered
        ));
        writer.close().await;
    }
}

/// BigQuery can refuse a token while no append is under way. It ends the stream then, and the next
/// append is the first to find out.
#[nervix_primitives::test]
async fn a_token_bigquery_refuses_between_two_appends_is_replaced_after_the_next_one() {
    let readings = Readings::new();
    let mut writer = Writer::open(
        sign_in(1, FULL_HOUR)
            .into_iter()
            .chain(sign_in(2, FULL_HOUR)),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            append_step(
                FIRST,
                readings.append(0, true),
                WriteReply::MessageThenFailure(
                    confirmed(),
                    Status::unauthenticated("the token was revoked"),
                ),
            ),
            append_step(SECOND, readings.append(1, true), confirmation()),
        ],
        5_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    writer.deliver(0).await;
    writer.until_stream_ends().await;

    let key = EmitterRowWriteKey::issue();
    let refused = writer.publish(&[(key, 1)]).await;
    assert!(matches!(
        refused.answers[0].answer,
        RowWriteAnswer::NotWritten
    ));
    let reason = reason(&refused);
    assert!(reason.contains("UNAUTHENTICATED"), "{reason}");
    let retried = writer.publish(&[(key, 1)]).await;
    assert!(retried.infrastructure_error.is_none());
    assert!(matches!(
        retried.answers[0].answer,
        RowWriteAnswer::Delivered
    ));
    writer.close().await;
}

/// A stream that ends without a reason says nothing about its token, so the next one opens with it.
#[nervix_primitives::test]
async fn a_stream_that_ends_without_a_reason_keeps_its_token() {
    let readings = Readings::new();
    let mut writer = Writer::open(
        sign_in(1, FULL_HOUR),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            append_step(
                FIRST,
                readings.append(0, true),
                WriteReply::MessageThenFailure(confirmed(), Status::ok("")),
            ),
            append_step(FIRST, readings.append(1, true), confirmation()),
        ],
        5_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    writer.deliver(0).await;
    writer.until_stream_ends().await;

    let key = EmitterRowWriteKey::issue();
    let unsent = writer.publish(&[(key, 1)]).await;
    assert!(matches!(
        unsent.answers[0].answer,
        RowWriteAnswer::NotWritten
    ));
    let reason = reason(&unsent);
    assert!(reason.contains("closed before send"), "{reason}");
    let retried = writer.publish(&[(key, 1)]).await;
    assert!(retried.infrastructure_error.is_none());
    assert!(matches!(
        retried.answers[0].answer,
        RowWriteAnswer::Delivered
    ));
    writer.close().await;
}

/// What BigQuery writes can hold anything, so no error repeats it.
#[nervix_primitives::test]
async fn a_table_check_that_fails_repeats_nothing_bigquery_wrote() {
    const WRITTEN: &str = "secret text";
    for (response, expected) in [
        (
            RestBody::Json(json!({ "schema": WRITTEN })),
            "could not be parsed as table metadata",
        ),
        (
            RestBody::EndsConnection(WRITTEN),
            "REST tables.get failed to reach endpoint",
        ),
    ] {
        let mut check = table_check(FIRST, StatusCode::OK);
        check.response = response;
        let mut writer = Writer::open(sign_in(1, FULL_HOUR), vec![check], vec![], 5_000).await;
        let failed = writer
            .verify()
            .await
            .expect_err("BigQuery described no table");
        assert_eq!(
            failed.current_context().outcome(),
            ConnectorOutcome::Transient
        );
        for rendered in [
            EntityVerificationError::description(&failed).expect("the error names the table"),
            format!("{failed:#}"),
            format!("{failed:?}"),
        ] {
            assert!(rendered.contains(expected), "{rendered}");
            assert!(!rendered.contains(WRITTEN), "{rendered}");
        }
        writer.close().await;
    }
}

#[nervix_primitives::test]
async fn a_failed_sign_in_sends_nothing_and_keeps_what_is_known_of_each_write() {
    let readings = Readings::new();
    let mut throttled = Expected::answer(WRITER, StatusCode::TOO_MANY_REQUESTS, "{}");
    if let Reply::Answers { headers, .. } = &mut throttled.reply {
        headers.insert("retry-after", HeaderValue::from_static("7"));
    }
    let denied = json!({"error": {"code": 403, "status": "PERMISSION_DENIED"}}).to_string();
    let [machine_3, _] = sign_in(3, FULL_HOUR);
    let [machine_4, _] = sign_in(4, FULL_HOUR);
    let mut writer = Writer::open(
        sign_in(1, ALREADY_DUE)
            .into_iter()
            .chain(sign_in(2, ALREADY_DUE))
            .chain([machine_3, throttled])
            .chain([
                machine_4,
                Expected::answer(WRITER, StatusCode::FORBIDDEN, denied),
            ])
            .chain(sign_in(3, FULL_HOUR)),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            append_step(
                SECOND,
                readings.append(0, true),
                WriteReply::EndWithoutReply,
            ),
            append_step(THIRD, readings.append(0, true), confirmation()),
            append_step(THIRD, readings.append(1, false), confirmation()),
        ],
        5_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    let uncertain = EmitterRowWriteKey::issue();
    let fresh = EmitterRowWriteKey::issue();
    let lost = writer.publish(&[(uncertain, 0)]).await;
    assert!(lost.answers.is_empty());

    for (text, hinted, class) in [
        (
            format!(
                "could not verify service account '{ACCOUNT}': Google's IAM service answered HTTP \
                 429"
            ),
            Some(Duration::from_secs(7)),
            EmitterWriteError::Publish {
                connector: BIGQUERY.keyword(),
            },
        ),
        (
            format!(
                "access to service account '{ACCOUNT}' was refused: this machine's own service \
                 account may not act as it: Google's IAM service answered HTTP 403 \
                 PERMISSION_DENIED"
            ),
            None,
            EmitterWriteError::Misconfigured {
                connector: BIGQUERY.keyword(),
            },
        ),
    ] {
        let failed = writer.publish(&[(uncertain, 0), (fresh, 1)]).await;
        assert_eq!(reason(&failed), text);
        // BigQuery may have taken the first write, and certainly has not seen the second.
        assert_eq!(failed.answers.len(), 1);
        assert_eq!(failed.answers[0].id, EmitterRecordId::new(1));
        assert!(matches!(
            failed.answers[0].answer,
            RowWriteAnswer::NotWritten
        ));
        let error = failed.infrastructure_error.expect("checked above");
        let hint = error.downcast_ref::<BackoffHint>().map(BackoffHint::delay);
        assert_eq!(hint, hinted);
        assert_eq!(
            std::mem::discriminant(error.current_context()),
            std::mem::discriminant(&class)
        );
    }

    let repaired = writer.publish(&[(uncertain, 0), (fresh, 1)]).await;
    assert!(repaired.infrastructure_error.is_none());
    assert_eq!(repaired.answers.len(), 2);
    writer.close().await;
}

#[nervix_primitives::test]
async fn an_append_that_is_cut_off_ends_its_stream() {
    let readings = Readings::new();
    let (received, arrived) = oneshot::channel();
    let mut held = append_step(FIRST, readings.append(1, false), confirmation());
    held.received = Some(received);
    held.timing = ReplyTime::Stalled;
    let mut writer = Writer::open(
        sign_in(1, FULL_HOUR),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            append_step(FIRST, readings.append(0, true), confirmation()),
            held,
            append_step(FIRST, readings.append(2, true), confirmation()),
        ],
        60_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    writer.deliver(0).await;

    let cut_off = [(EmitterRowWriteKey::issue(), 1)];
    nervix_primitives::select! {
        _ = writer.publish(&cut_off) => panic!("BigQuery never answers this append"),
        arrived = arrived => arrived.expect("the append reached BigQuery"),
    }
    assert!(writer.emitter.has_unsettled_delivery());
    // The answer to the append that was cut off can only arrive on its own stream.
    writer.deliver(2).await;
    writer.close().await;
}

#[nervix_primitives::test]
async fn a_write_that_is_cut_off_during_its_sign_in_was_never_sent() {
    let readings = Readings::new();
    let [machine, account] = sign_in(1, FULL_HOUR);
    let mut writer = Writer::open(
        [
            Expected::stall(SignInStep::MachineIdentity),
            machine,
            account,
        ],
        vec![table_check(FIRST, StatusCode::OK)],
        vec![append_step(FIRST, readings.append(0, true), confirmation())],
        60_000,
    )
    .await;

    let services = StdArc::clone(&writer.services);
    let google_was_asked = async {
        while services.outstanding() == 3 {
            yield_now().await;
        }
    };
    let cut_off = [(EmitterRowWriteKey::issue(), 0)];
    nervix_primitives::select! {
        _ = writer.publish(&cut_off) => panic!("Google never answers this sign-in"),
        () = google_was_asked => {}
    }
    assert!(!writer.emitter.has_unsettled_delivery());
    // The next write signs in anew. Nothing of the sign-in that was cut off holds it up.
    writer.deliver(0).await;
    writer.close().await;
}

#[nervix_primitives::test]
async fn an_append_on_a_stream_that_never_opens_may_have_been_stored() {
    let readings = Readings::new();
    let (received, arrived) = oneshot::channel();
    let mut held = append_step(FIRST, readings.append(0, true), WriteReply::NeverOpens);
    held.received = Some(received);
    let mut writer = Writer::open(
        sign_in(1, FULL_HOUR),
        vec![table_check(FIRST, StatusCode::OK)],
        vec![
            held,
            append_step(FIRST, readings.append(0, true), confirmation()),
        ],
        1_000,
    )
    .await;
    writer.verify().await.expect("the table fits");
    let key = EmitterRowWriteKey::issue();
    let lost = writer.publish(&[(key, 0)]).await;
    timeout(Duration::from_secs(10), arrived)
        .await
        .expect("the append arrived before its deadline passed")
        .expect("BigQuery took the append");
    assert!(lost.answers.is_empty(), "nobody knows what became of it");
    assert!(reason(&lost).contains("AppendRows did not finish within timeout_ms 1s"));
    assert!(writer.emitter.has_unsettled_delivery());

    let repeated = writer.publish(&[(key, 0)]).await;
    assert!(repeated.infrastructure_error.is_none());
    assert!(!writer.emitter.has_unsettled_delivery());
    writer.close().await;
}

#[nervix_primitives::test]
async fn two_emitters_share_one_sign_in_and_the_clients_one_request_place() {
    let readings = Readings::new();
    let mut first = Writer::open(
        sign_in(1, FULL_HOUR),
        vec![
            table_check(FIRST, StatusCode::OK),
            table_check(FIRST, StatusCode::OK),
        ],
        vec![
            append_step(FIRST, readings.append(0, true), confirmation()),
            append_step(FIRST, readings.append(0, true), confirmation()),
        ],
        5_000,
    )
    .await;
    let Authorization::ServiceAccount { sign_in, .. } = &first.emitter.authorization else {
        panic!("the client signs in as a service account");
    };
    let sign_in = sign_in.clone();
    let places = Arc::new(ClientPlaces::new(std::num::NonZeroU32::MIN));
    let origin = first
        .peer
        .origin()
        .as_str()
        .trim_end_matches('/')
        .to_owned();
    let files = tempfile::tempdir().expect("a directory for the client's files");
    let config = config_for_peer(files.path(), &origin, first.peer.authority());
    let mut settings = BigQuerySettings::parse(&config).expect("the client is valid");
    settings.sign_in = SignInSettings::WorkloadServiceAccount(account());
    let mut second =
        BigQueryTableEmitter::open_with(settings, plan_for(config), first.host.leasing(sign_in))
            .await
            .expect("the second emitter opens");
    for emitter in [&mut first.emitter, &mut second] {
        let lease = PooledClientLease::without_pool(places.clone(), ());
        emitter.places = RequestPlaces(Some(lease));
    }

    // Each of them needs the client's only place and its token at the same time.
    let columns = ["device_id".to_owned(), "temperature".to_owned()];
    let write = || EmitterRowWrite {
        id: EmitterRecordId::new(0),
        key: EmitterRowWriteKey::issue(),
        rows: MappedEmitterRows {
            target_columns: &columns,
            carriers: vec![MappedEmitterCarrier {
                batch_index: 0,
                batch: &readings.batch,
                selected_rows: &[0],
                occurred_at: Timestamp::from_unix_nanos(100),
                acknowledgements: None,
            }],
        },
    };
    let (one, other) = futures_util::join!(
        first.emitter.publish(vec![write()]),
        second.publish(vec![write()])
    );
    for outcome in [one, other] {
        let parts = outcome.into_parts();
        assert!(parts.infrastructure_error.is_none());
        assert_eq!(parts.answers.len(), 1);
    }
    assert_eq!(first.host.observations().sign_ins.len(), 2);
    first.close().await;
}

#[nervix_primitives::test]
async fn an_emitter_opens_only_with_the_sign_in_its_client_shares() {
    let mut environment = DependencyEnvironment::from_environment("bq-no-sign-in".to_owned());
    let peer = environment
        .start_bigquery_peer(Vec::new(), Vec::new())
        .await
        .expect("the scripted BigQuery starts");
    let files = tempfile::tempdir().expect("a directory for the client's files");
    let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
    let config = config_for_peer(files.path(), &origin, peer.authority());
    let mut settings = BigQuerySettings::parse(&config).expect("the client is valid");
    settings.sign_in = SignInSettings::WorkloadServiceAccount(account());
    let dns = nervix_dns::DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .expect("the system's resolver loads");
    let host = FakeEmitterHost::on(nervix_execution::Executor::default()).with_dns(dns);
    let opened = BigQueryTableEmitter::open_with(settings, plan_for(config), host.host()).await;
    let Err(refused) = opened else {
        panic!("the node shares no sign-in with this emitter");
    };
    assert!(matches!(
        refused.current_context(),
        EmitterOpenError::Initialize { .. }
    ));
    assert_eq!(
        refused.downcast_ref::<HostServiceError>(),
        Some(&HostServiceError::PooledClientNotLeased)
    );
    peer.close().await.expect("BigQuery was asked nothing");
}
