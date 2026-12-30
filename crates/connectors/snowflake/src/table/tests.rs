//! Outside the layer order: the whole emitter against a scripted account, from opening it to what
//! the host is told about every write.

use std::{collections::BTreeSet, num::NonZeroU32, pin::pin, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use error_stack::{AttachmentKind, FrameKind};
use http::StatusCode;
use nervix_connector::{EmitterConnector as _, EmitterRecordId, HostServiceError};
use nervix_connector_fake::{FakeEmitterHost, FakePooledClientWaits};
use nervix_execution::HeldAccount;
use nervix_models::{
    BatchMessageLimit, EmitterEntityCapabilities, ExternalErrorCode, MessageErrorOperation,
    RaisedMessageError, RejectedErrorClass,
};
use nervix_primitives::{sync::StdArc, time::timeout};
use nervix_test_environment::snowflake::{CapturedRequest, ScriptedReply};
use serde_json::{Value as Json, json};
use uuid::Uuid;

use super::*;
use crate::{
    table::test_table::{HandedBatch, HandedRows, batch, column, mapped, number, plan},
    test_account::{
        HANDLE, MISSING_HOST, Settings, TOKEN, TestAccount, executor_with, failed,
        failed_as_finished, finished, inserted, refused, result, running,
    },
    test_catalog::{FACTS, LAST_DDL, ShownColumn, ShownTable, autocommit},
};

/// A value of a row, which no message may show.
const SECRET: &str = "secret-of-a-row";
/// The requests that one check of a table takes.
const LOOKUPS: usize = 3;

fn readings() -> ShownTable {
    ShownTable::with(vec![
        ShownColumn::number("Id", 19, 0).required(),
        ShownColumn::text("Note", 20),
    ])
}

fn readings_batch(ids: &[i64], notes: &[&str]) -> RecordBatch {
    let ids: ArrayRef = StdArc::new(Int64Array::from(ids.to_vec()));
    let notes: ArrayRef = StdArc::new(StringArray::from(notes.to_vec()));
    batch(&[("Id", ids), ("Note", notes)])
}

fn rows(ids: &[i64], notes: &[&str]) -> HandedRows {
    HandedRows::every(readings_batch(ids, notes))
}

fn two_rows() -> HandedRows {
    rows(&[1, 2], &["one", SECRET])
}

fn limits(max_messages: u32, max_size: &str) -> EmitterBatchPolicy {
    EmitterBatchPolicy {
        max_messages: BatchMessageLimit::try_from(max_messages).expect("the number is allowed"),
        max_size: max_size
            .parse()
            .expect("the size is written as Plexus takes it"),
    }
}

/// What the host learns from one attempt at one write.
struct Attempt {
    answer: Option<RowWriteAnswer>,
    failure: Option<Report<EmitterWriteError>>,
}

impl Attempt {
    fn delivered(self) {
        assert!(matches!(self.answer, Some(RowWriteAnswer::Delivered)));
        assert!(self.failure.is_none());
    }

    /// The failure of a write whose rows are free to be written again.
    fn not_written(self) -> Failure {
        assert!(matches!(self.answer, Some(RowWriteAnswer::NotWritten)));
        Failure(self.failure.expect("the host is told why"))
    }

    /// The failure of a write whose rows may be in the table.
    fn unanswered(self) -> Failure {
        assert!(self.answer.is_none());
        Failure(self.failure.expect("the host is told why"))
    }

    /// The error every row of a refused write gets once it is written alone.
    fn refused(self) -> RaisedMessageError<RejectedErrorClass> {
        assert!(self.failure.is_none());
        let Some(RowWriteAnswer::Refused(error)) = self.answer else {
            panic!("the write is refused: {:?}", self.answer);
        };
        assert_shows_no_secret(&error.message);
        error
    }
}

struct Failure(Report<EmitterWriteError>);

impl Failure {
    fn outcome(&self) -> ConnectorOutcome {
        self.0.current_context().outcome()
    }

    fn code(&self) -> Option<&str> {
        let code = self.0.downcast_ref::<ExternalErrorCode>()?;
        Some(code.as_str())
    }

    /// What `DESCRIBE EMITTER` says about it.
    fn message(&self) -> String {
        let report = &self.0;
        assert_shows_no_secret(&format!("{report:#}"));
        assert_shows_no_secret(&format!("{report:?}"));
        if let Some(description) = EntityVerificationError::description(report) {
            return description;
        }
        for frame in report.frames() {
            if let FrameKind::Attachment(AttachmentKind::Printable(message)) = frame.kind() {
                return message.to_string();
            }
        }
        panic!("the failure has a message: {report:?}");
    }
}

fn assert_shows_no_secret(text: &str) {
    for secret in [
        TOKEN,
        SECRET,
        "secret-of-a-request",
        "https://localhost",
        "/api/",
    ] {
        assert!(!text.contains(secret), "{text}");
    }
}

/// One request for a write.
#[derive(Debug, PartialEq, Eq)]
struct Insert {
    id: String,
    is_repeated: bool,
    body: String,
}

impl Insert {
    fn of(request: &CapturedRequest) -> Self {
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/api/v2/statements");
        let query = request.query.as_deref().expect("a request has an ID");
        let query = query.strip_prefix("requestId=").expect("the ID is first");
        let (query, is_repeated) = match query.strip_suffix("&retry=true") {
            Some(query) => (query, true),
            None => (query, false),
        };
        let id = query
            .strip_suffix("&async=true")
            .expect("the statement is to be named at once");
        Self {
            id: id.to_owned(),
            is_repeated,
            body: String::from_utf8(request.body.clone()).expect("the body is text"),
        }
    }

    fn body(&self) -> Json {
        serde_json::from_str(&self.body).expect("the body is JSON")
    }
}

/// An emitter whose client has one place for requests, on a node with nothing else to do.
struct Fixture {
    account: TestAccount,
    executor: Executor,
    host: FakeEmitterHost,
    places: Arc<ClientPlaces>,
    emitter: SnowflakeTableEmitter,
}

impl Fixture {
    async fn open(
        replies: Vec<ScriptedReply>,
        table: &ShownTable,
        batch: EmitterBatchPolicy,
        executor: Executor,
    ) -> Self {
        let account = TestAccount::answering(replies).await;
        let host = FakeEmitterHost::on(executor.clone()).with_dns(account.dns());
        let places = Arc::new(ClientPlaces::new(NonZeroU32::MIN));
        let waits = FakePooledClientWaits::default();
        let lease = PooledClientLease::new(places.clone(), waits, ());
        let mut values = Vec::new();
        for column in &table.columns {
            let data_type = match column.data_type.as_str() {
                "TEXT" => arrow_schema::DataType::Utf8,
                _ => arrow_schema::DataType::Int64,
            };
            values.push((column.name.as_str(), data_type));
        }
        let config = SnowflakeTableEmitterConfig {
            config: account.settings().0,
            table: SnowflakeTableName::parse("Measurements").expect("the name is allowed"),
            mapped: mapped(&values),
            batch,
        };
        let leased = EmitterHost::leasing_client_places(host.clone(), lease);
        let emitter = SnowflakeTableEmitter::open(config, leased)
            .await
            .expect("the settings describe a client");
        Self {
            account,
            executor,
            host,
            places,
            emitter,
        }
    }

    /// An emitter that has checked its table, and an account that then gives `replies`.
    async fn checked(replies: Vec<ScriptedReply>) -> Self {
        Self::checked_with(replies, limits(1_000, "1MiB")).await
    }

    async fn checked_with(replies: Vec<ScriptedReply>, batch: EmitterBatchPolicy) -> Self {
        let mut every_reply = readings().lookups().to_vec();
        every_reply.extend(replies);
        let mut fixture = Self::open(every_reply, &readings(), batch, Executor::default()).await;
        fixture.verify().await.expect("the table takes the values");
        fixture
    }

    /// Checks the table as the host does when it resumes the emitter.
    async fn verify(&mut self) -> error_stack::Result<(), EntityVerificationError> {
        assert!(self.emitter.needs_resume());
        let verification = self
            .emitter
            .verify_entity()
            .expect("the table is not known");
        let verified = verification.await;
        assert_eq!(self.emitter.needs_resume(), verified.is_err());
        self.assert_holds_nothing();
        verified
    }

    async fn prepare(&mut self, handed: &HandedRows) -> EmitterWriteResult<RowWritePreparation> {
        let prepared = self.emitter.prepare(handed.rows()).await;
        self.assert_holds_nothing();
        prepared
    }

    /// One attempt at the write of `handed` that the host calls `key`.
    async fn publish(&mut self, handed: &HandedRows, key: EmitterRowWriteKey) -> Attempt {
        let id = EmitterRecordId::new(7);
        let write = EmitterRowWrite {
            id,
            key,
            rows: handed.rows(),
        };
        let outcome = self.emitter.publish(vec![write]).await.into_parts();
        self.assert_holds_nothing();
        let mut answers = outcome.answers;
        let answer = answers.pop();
        assert!(answers.is_empty(), "one write gets one answer");
        if let Some(answer) = &answer {
            assert_eq!(answer.id, id);
        }
        Attempt {
            answer: answer.map(|answered| answered.answer),
            failure: outcome.infrastructure_error,
        }
    }

    /// Nothing waits for the emitter while the host does not ask it for anything.
    fn assert_holds_nothing(&self) {
        assert_eq!(self.executor.snapshot().data.total_bytes, 0);
        assert_eq!(self.places.used().running, 0);
    }

    /// Every request after the first `before`.
    fn requests(&self, before: usize) -> Vec<CapturedRequest> {
        self.account.requests().split_off(before)
    }

    /// Every request after the first `before`, each of which is one for a write.
    fn inserts(&self, before: usize) -> Vec<Insert> {
        self.requests(before).iter().map(Insert::of).collect()
    }
}

/// The rows of each prepared write.
fn written_rows(preparation: &RowWritePreparation) -> Vec<Vec<(usize, usize)>> {
    let mut writes = Vec::new();
    for write in &preparation.writes {
        let mut rows = Vec::new();
        for position in &write.members {
            rows.push((position.batch_index, position.row_index));
        }
        writes.push(rows);
    }
    writes
}

#[nervix_primitives::test]
async fn rows_are_appended_by_one_insert_under_the_key_of_their_write() {
    let mut fixture = Fixture::checked(vec![inserted(2)]).await;
    assert!(fixture.emitter.verify_entity().is_none());
    let rows = two_rows();
    let preparation = fixture.prepare(&rows).await.expect("the table is known");
    assert_eq!(written_rows(&preparation), [[(0, 0), (0, 1)]]);
    assert!(preparation.rejected.is_empty());

    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.delivered();

    let inserts = fixture.inserts(LOOKUPS);
    let [insert] = inserts.as_slice() else {
        panic!("one insert writes both rows: {inserts:?}");
    };
    assert_eq!(insert.id, Uuid::from(key).to_string());
    assert!(!insert.is_repeated);
    let body = insert.body();
    let statement = body["statement"].as_str().expect("the statement is a text");
    assert!(statement.starts_with("INSERT INTO "), "{statement}");
    let bound = |number: usize| body["bindings"][number.to_string()]["value"].clone();
    assert_eq!(
        [bound(1), bound(2), bound(3), bound(4)],
        ["1", "one", "2", SECRET]
    );

    let size = u64::try_from(insert.body.len()).expect("a size");
    let observed = fixture.host.observations();
    assert_eq!(
        observed.payloads,
        [EmitterPayloadMeasurement::sized(2, size)]
    );
    assert_eq!(observed.subdivisions, 0);
    let finish = fixture.emitter.finish(Instant::now()).await;
    assert!(matches!(finish, Ok(EmitterFinish::NothingHeld)));
}

#[nervix_primitives::test]
async fn a_write_without_a_clear_answer_is_repeated_unchanged_under_its_key() {
    for unclear in [
        ScriptedReply::Disconnect,
        ScriptedReply::Raw {
            status: StatusCode::BAD_GATEWAY,
            headers: Vec::new(),
            body: b"<html>secret-of-a-request</html>".to_vec(),
        },
        ScriptedReply::raw_json(StatusCode::OK, "{"),
        ScriptedReply::raw_json(StatusCode::OK, "{}"),
        refused(StatusCode::SERVICE_UNAVAILABLE, None),
    ] {
        let mut fixture = Fixture::checked(vec![unclear, inserted(2)]).await;
        let rows = two_rows();
        let key = EmitterRowWriteKey::issue();
        let lost = fixture.publish(&rows, key).await.unanswered();
        assert_eq!(lost.outcome(), ConnectorOutcome::Transient);
        let message = lost.message();
        assert!(
            message.starts_with("SNOWFLAKE insert failed: "),
            "{message}"
        );
        // The table is still the one that was checked.
        assert!(!fixture.emitter.needs_resume());

        fixture.publish(&rows, key).await.delivered();
        let inserts = fixture.inserts(LOOKUPS);
        let [first, second] = inserts.as_slice() else {
            panic!("the insert is sent twice: {inserts:?}");
        };
        assert!(!first.is_repeated && second.is_repeated);
        assert_eq!(first.id, second.id);
        assert_eq!(first.body, second.body);
        assert_eq!(fixture.host.observations().payloads.len(), 2);
    }
}

#[nervix_primitives::test]
async fn a_write_that_was_cut_off_is_repeated_and_never_begun_anew() {
    let mut fixture = Fixture::checked(vec![ScriptedReply::Silence, inserted(2)]).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    {
        let write = EmitterRowWrite {
            id: EmitterRecordId::new(0),
            key,
            rows: rows.rows(),
        };
        let mut publish = pin!(fixture.emitter.publish(vec![write]));
        // The host drops an attempt when the time it has for a stop is over.
        while fixture.account.requests().len() <= LOOKUPS {
            let attempt = timeout(Duration::from_millis(5), publish.as_mut()).await;
            assert!(attempt.is_err(), "the account does not answer");
        }
    }
    fixture.assert_holds_nothing();
    fixture.publish(&rows, key).await.delivered();
    let inserts = fixture.inserts(LOOKUPS);
    let [first, second] = inserts.as_slice() else {
        panic!("the insert is sent twice: {inserts:?}");
    };
    assert!(!first.is_repeated && second.is_repeated);
    assert_eq!((&first.id, &first.body), (&second.id, &second.body));
}

#[nervix_primitives::test]
async fn a_statement_snowflake_named_is_asked_for_and_not_sent_again() {
    let replies = vec![running(), ScriptedReply::Disconnect, inserted(2)];
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.unanswered().message();
    fixture.publish(&rows, key).await.delivered();
    let mut asked = Vec::new();
    for request in fixture.requests(LOOKUPS) {
        asked.push((request.method, request.path));
    }
    let status = format!("/api/v2/statements/{HANDLE}");
    let get = || ("GET".to_owned(), status.clone());
    let post = ("POST".to_owned(), "/api/v2/statements".to_owned());
    assert_eq!(asked, [post, get(), get()]);
    // A question about a statement is no payload.
    assert_eq!(fixture.host.observations().payloads.len(), 1);
}

/// The repeat of an insert that had failed can be answered with its error under the status of a
/// success. That answer settles nothing, and the status of the statement it names does.
#[nervix_primitives::test]
async fn an_insert_whose_failure_was_lost_is_settled_by_its_status() {
    let replies = vec![
        ScriptedReply::Disconnect,
        failed_as_finished("100072", "22000"),
        failed("100072", "22000"),
    ];
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.unanswered().message();
    let unclear = fixture.publish(&rows, key).await.unanswered();
    assert_eq!(unclear.outcome(), ConnectorOutcome::Transient);
    unclear.message();
    let refused = fixture.publish(&rows, key).await.refused();
    assert_eq!(refused.class, RejectedErrorClass::Refused);
    let mut asked = Vec::new();
    for request in fixture.requests(LOOKUPS) {
        asked.push((request.method, request.path));
    }
    let post = || ("POST".to_owned(), "/api/v2/statements".to_owned());
    let status = ("GET".to_owned(), format!("/api/v2/statements/{HANDLE}"));
    assert_eq!(asked, [post(), post(), status]);
}

#[nervix_primitives::test]
async fn a_statement_that_states_another_count_confirms_nothing() {
    for stated in [1, 3] {
        let mut fixture = Fixture::checked(vec![inserted(stated), inserted(2)]).await;
        let rows = two_rows();
        let key = EmitterRowWriteKey::issue();
        let miscounted = fixture.publish(&rows, key).await.unanswered();
        assert_eq!(miscounted.outcome(), ConnectorOutcome::Transient);
        assert_eq!(
            miscounted.message(),
            format!(
                "SNOWFLAKE insert failed: the statement states {stated} appended rows instead of 2"
            )
        );
        fixture.publish(&rows, key).await.delivered();
        let methods: Vec<String> = fixture
            .requests(LOOKUPS)
            .into_iter()
            .map(|request| request.method)
            .collect();
        assert_eq!(methods, ["POST", "GET"]);
    }
}

#[nervix_primitives::test]
async fn a_statement_snowflake_no_longer_knows_is_sent_again_under_its_key() {
    let replies = vec![running(), refused(StatusCode::NOT_FOUND, None), inserted(2)];
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    let forgotten = fixture.publish(&rows, key).await.unanswered();
    assert_eq!(
        forgotten.message(),
        "SNOWFLAKE insert failed: the statement is no longer known"
    );
    fixture.publish(&rows, key).await.delivered();
    let mut requests = fixture.requests(LOOKUPS);
    let first = Insert::of(&requests.remove(0));
    requests.remove(0);
    let second = Insert::of(&requests.remove(0));
    assert!(second.is_repeated);
    assert_eq!((&first.id, &first.body), (&second.id, &second.body));
}

#[nervix_primitives::test]
async fn a_table_that_changed_is_read_again_before_the_rows_are_written() {
    let changed = ShownTable {
        last_ddl: Some(LAST_DDL + 1),
        ..readings()
    };
    let mut replies = vec![inserted(0)];
    replies.extend(changed.lookups());
    replies.push(inserted(2));
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    let failure = fixture.publish(&rows, key).await.not_written();
    assert_eq!(failure.outcome(), ConnectorOutcome::Transient);
    assert_eq!(
        failure.message(),
        "SNOWFLAKE insert failed: the table changed after it was checked, so no row was appended"
    );
    fixture.verify().await.expect("the table takes the values");
    // Rows that were not written may be written in any other way, under a key of their own.
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.delivered();
    let first = Insert::of(&fixture.requests(LOOKUPS)[0]);
    let second = Insert::of(&fixture.requests(LOOKUPS)[1 + LOOKUPS]);
    assert!(!second.is_repeated);
    assert_ne!(first.id, second.id);
    assert_ne!(first.body, second.body);
}

/// The host divides rows and writes them one write after the other, and the emitter may have read
/// the table again in between.
#[nervix_primitives::test]
async fn rows_the_table_takes_no_longer_are_not_sent_and_divided_again() {
    let narrow = ShownTable::with(vec![
        ShownColumn::number("Id", 19, 0).required(),
        ShownColumn::text("Note", 2),
    ]);
    let lookups = narrow.lookups().to_vec();
    let policy = limits(1_000, "1MiB");
    let mut fixture = Fixture::open(lookups, &narrow, policy, Executor::default()).await;
    fixture.verify().await.expect("the table takes the values");
    let key = EmitterRowWriteKey::issue();
    let failure = fixture.publish(&two_rows(), key).await.not_written();
    assert_eq!(failure.outcome(), ConnectorOutcome::Transient);
    let message = failure.message();
    assert!(
        message.starts_with(
            "SNOWFLAKE insert was not sent: the table does not take a value of the rows"
        ),
        "{message}"
    );
    assert!(fixture.inserts(LOOKUPS).is_empty());
    assert!(
        fixture.emitter.needs_resume(),
        "the rows are divided for the definition the table has now"
    );
}

#[nervix_primitives::test]
async fn a_repeated_write_keeps_its_statement_whatever_the_table_is_by_now() {
    let changed = ShownTable {
        last_ddl: Some(LAST_DDL + 1),
        ..readings()
    };
    let mut replies = vec![ScriptedReply::Disconnect];
    replies.extend(changed.lookups());
    replies.push(inserted(2));
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.unanswered().message();
    // Something else showed that the table may have changed.
    fixture.emitter.plan = None;
    fixture.verify().await.expect("the table takes the values");
    fixture.publish(&rows, key).await.delivered();
    let first = Insert::of(&fixture.requests(LOOKUPS)[0]);
    let second = Insert::of(&fixture.requests(LOOKUPS)[1 + LOOKUPS]);
    assert!(second.is_repeated);
    assert_eq!((&first.id, &first.body), (&second.id, &second.body));
}

#[nervix_primitives::test]
async fn a_write_the_host_gave_up_does_not_touch_the_next_one() {
    let mut fixture =
        Fixture::checked(vec![running(), ScriptedReply::Disconnect, inserted(2)]).await;
    let rows = two_rows();
    let given_up = EmitterRowWriteKey::issue();
    fixture
        .publish(&rows, given_up)
        .await
        .unanswered()
        .message();
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.delivered();
    let next = Insert::of(&fixture.requests(LOOKUPS)[2]);
    assert_eq!(next.id, Uuid::from(key).to_string());
    assert!(!next.is_repeated);
}

#[nervix_primitives::test]
async fn rows_that_snowflake_refuses_are_answered_as_refused() {
    use RejectedErrorClass::{DestinationLimit, Refused};

    for (reply, class, code) in [
        (failed("100072", "22000"), Refused, "100072 (22000)"),
        (failed("100038", "22018"), Refused, "100038 (22018)"),
        (
            refused(StatusCode::PAYLOAD_TOO_LARGE, None),
            DestinationLimit,
            "413",
        ),
    ] {
        let mut fixture = Fixture::checked(vec![reply]).await;
        let key = EmitterRowWriteKey::issue();
        let error = fixture.publish(&two_rows(), key).await.refused();
        assert_eq!(error.class, class);
        assert_eq!(error.operation, MessageErrorOperation::Publish);
        assert_eq!(
            error.message,
            format!("SNOWFLAKE rejected record with {code}")
        );
        let external_code = error.external_code.expect("the answer has a code");
        assert_eq!(external_code.as_str(), code);
        // The rows were wrong, not the table.
        assert!(!fixture.emitter.needs_resume());
    }
}

#[nervix_primitives::test]
async fn a_failure_that_is_not_the_rows_frees_them_and_says_what_to_change() {
    use ConnectorOutcome::{Misconfiguration, Transient};

    let request =
        "the request failed: the answer gives no outcome: the request was refused: HTTP status ";
    for (reply, outcome, code, reason) in [
        (
            failed("002003", "42S02"),
            Misconfiguration,
            Some("002003 (42S02)"),
            "the statement failed: 002003 (42S02)".to_owned(),
        ),
        (
            refused(StatusCode::UNAUTHORIZED, Some("390303")),
            Misconfiguration,
            Some("390303"),
            format!("{request}401 Unauthorized, 390303"),
        ),
        (
            refused(StatusCode::UNPROCESSABLE_ENTITY, Some("390201")),
            Misconfiguration,
            Some("390201"),
            format!("{request}422 Unprocessable Entity, 390201"),
        ),
        (
            failed("000603", "XX000"),
            Transient,
            Some("000603 (XX000)"),
            "the statement failed: 000603 (XX000)".to_owned(),
        ),
        (
            refused(StatusCode::TOO_MANY_REQUESTS, None),
            Transient,
            Some("429"),
            format!("{request}429 Too Many Requests, no code"),
        ),
    ] {
        let mut fixture = Fixture::checked(vec![reply]).await;
        let key = EmitterRowWriteKey::issue();
        let failure = fixture.publish(&two_rows(), key).await.not_written();
        assert_eq!(failure.outcome(), outcome, "{reason}");
        assert_eq!(failure.code(), code, "{reason}");
        assert_eq!(
            failure.message(),
            format!("SNOWFLAKE insert failed: {reason}")
        );
        // The table may be gone or closed to the role by now, so it is checked again.
        assert_eq!(fixture.emitter.needs_resume(), outcome == Misconfiguration);
    }
}

#[nervix_primitives::test]
async fn a_token_that_is_refused_after_a_lost_answer_leaves_the_write_open() {
    let unauthorized = refused(StatusCode::UNAUTHORIZED, Some("390303"));
    let replies = vec![ScriptedReply::Disconnect, unauthorized, inserted(2)];
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    fixture.publish(&rows, key).await.unanswered().message();
    // The first request may have been processed, whatever becomes of this one.
    let refused = fixture.publish(&rows, key).await.unanswered();
    assert_eq!(refused.outcome(), ConnectorOutcome::Misconfiguration);
    assert_eq!(refused.code(), Some("390303"));
    fixture.publish(&rows, key).await.delivered();
    let inserts = fixture.inserts(LOOKUPS);
    let repeated: Vec<bool> = inserts.iter().map(|insert| insert.is_repeated).collect();
    assert_eq!(repeated, [false, true, true]);
}

/// Snowflake can refuse a repeat before it looks for the statement, for example because the role
/// may no longer use the warehouse. The first request may have stored the rows by then.
#[nervix_primitives::test]
async fn a_repeat_that_becomes_no_statement_leaves_the_write_open() {
    for status in [
        StatusCode::UNPROCESSABLE_ENTITY,
        StatusCode::REQUEST_TIMEOUT,
    ] {
        let replies = vec![
            ScriptedReply::Disconnect,
            refused(status, Some("390201")),
            inserted(2),
        ];
        let mut fixture = Fixture::checked(replies).await;
        let rows = two_rows();
        let key = EmitterRowWriteKey::issue();
        fixture.publish(&rows, key).await.unanswered().message();
        let refused = fixture.publish(&rows, key).await.unanswered();
        assert_eq!(refused.outcome(), ConnectorOutcome::Misconfiguration);
        assert_eq!(refused.code(), Some("390201"));
        fixture.publish(&rows, key).await.delivered();
        let inserts = fixture.inserts(LOOKUPS);
        let [first, second, third] = inserts.as_slice() else {
            panic!("the insert is sent three times: {inserts:?}");
        };
        assert!(!first.is_repeated && second.is_repeated && third.is_repeated);
        for repeat in [second, third] {
            assert_eq!((&repeat.id, &repeat.body), (&first.id, &first.body));
        }
    }
}

/// Snowflake has taken the insert it names, so the refusal of a question about it frees no row.
#[nervix_primitives::test]
async fn a_question_that_is_refused_leaves_the_write_it_is_about_open() {
    let unauthorized = refused(StatusCode::UNAUTHORIZED, Some("390303"));
    let replies = vec![running(), unauthorized, inserted(2)];
    let mut fixture = Fixture::checked(replies).await;
    let rows = two_rows();
    let key = EmitterRowWriteKey::issue();
    let refused = fixture.publish(&rows, key).await.unanswered();
    assert_eq!(refused.outcome(), ConnectorOutcome::Misconfiguration);
    assert_eq!(refused.code(), Some("390303"));
    fixture.publish(&rows, key).await.delivered();
    let requests = fixture.requests(LOOKUPS);
    let asked: Vec<&str> = requests.iter().map(|asked| asked.method.as_str()).collect();
    assert_eq!(asked, ["POST", "GET", "GET"]);
}

#[nervix_primitives::test]
async fn an_answer_that_finds_no_memory_is_asked_for_again_once_there_is_some() {
    let mut long = result(
        &["number of rows inserted"],
        &[vec![Some("2".to_owned())]],
        &[],
    );
    long["message"] = Json::from("x".repeat(100_000));
    let long = ScriptedReply::json(StatusCode::OK, long);

    for (replies, asked) in [
        (vec![long.clone(), long.clone()], vec!["POST", "POST"]),
        (
            vec![running(), long.clone(), long],
            vec!["POST", "GET", "GET"],
        ),
    ] {
        let before_memory = LOOKUPS + asked.len() - 1;
        let mut fixture = Fixture::checked(replies).await;
        // Enough is left for the request, and too little for the answer.
        let capacity = fixture.executor.budget_capacity(DataKind::Emitting);
        let others = fixture
            .executor
            .reserve(DataKind::Emitting, capacity - 500_000)
            .await
            .expect("the node has the memory");
        let rows = two_rows();
        let write = EmitterRowWrite {
            id: EmitterRecordId::new(0),
            key: EmitterRowWriteKey::issue(),
            rows: rows.rows(),
        };
        {
            let mut publish = pin!(fixture.emitter.publish(vec![write]));
            while fixture.account.requests().len() < before_memory {
                let attempt = timeout(Duration::from_millis(5), publish.as_mut()).await;
                assert!(attempt.is_err(), "the answer does not fit");
            }
            let waited = timeout(Duration::from_millis(50), publish.as_mut()).await;
            assert!(waited.is_err(), "the node has no memory for the answer yet");
            assert_eq!(fixture.account.requests().len(), before_memory);
            drop(others);
            let outcome = publish.await.into_parts();
            assert!(outcome.infrastructure_error.is_none());
            assert!(matches!(
                outcome.answers[0].answer,
                RowWriteAnswer::Delivered
            ));
        }
        fixture.assert_holds_nothing();
        let mut methods = Vec::new();
        let mut submitted = Vec::new();
        for request in fixture.requests(LOOKUPS) {
            if request.method == "POST" {
                submitted.push(Insert::of(&request));
            }
            methods.push(request.method);
        }
        assert_eq!(methods, asked);
        for repeated in &submitted[1..] {
            assert!(repeated.is_repeated);
            assert_eq!(
                (&repeated.id, &repeated.body),
                (&submitted[0].id, &submitted[0].body)
            );
        }
    }
}

/// The error page of a proxy can be so long that the insert it answers does not fit beside it. The
/// insert was sent, so it stays open, and the next attempt needs no more memory than the first one.
#[nervix_primitives::test]
async fn an_answer_too_long_for_a_large_insert_holds_back_no_later_attempt() {
    // An answer is read in eight times its length, which here is nearly all the node has.
    let page = json!({"message": "x".repeat(130_000)});
    let page = ScriptedReply::json(StatusCode::SERVICE_UNAVAILABLE, page);
    let mut fixture = Fixture::checked(vec![page, inserted(300)]).await;
    fixture.emitter.executor = Executor::default()
        .reserve_allowance(DataKind::Emitting, 1024 * 1024)
        .await
        .expect("the node has the memory");
    let ids: Vec<i64> = (0..300).collect();
    let rows = rows(&ids, &vec!["note"; ids.len()]);
    let key = EmitterRowWriteKey::issue();
    let open = fixture.publish(&rows, key).await.unanswered();
    assert_eq!(open.outcome(), ConnectorOutcome::Transient);
    let message = open.message();
    assert!(
        message.starts_with(
            "SNOWFLAKE insert has no answer yet, and asking again failed: the node gave no memory \
             for the request"
        ),
        "{message}"
    );
    assert_eq!(fixture.inserts(LOOKUPS).len(), 1);
    fixture.publish(&rows, key).await.delivered();
    let inserts = fixture.inserts(LOOKUPS);
    let [first, second] = inserts.as_slice() else {
        panic!("each attempt sends one request, not {}", inserts.len());
    };
    assert!(!first.is_repeated);
    assert!(second.is_repeated);
    assert_eq!((&first.id, &first.body), (&second.id, &second.body));
}

#[test]
fn only_memory_the_node_can_have_is_worth_another_question() {
    let executor = executor_with(200 * 1024 * 1024);
    let capacity = executor.budget_capacity(DataKind::Emitting);
    assert_eq!(more_room(&executor, 1_000, capacity + 1), None);
    let more = more_room(&executor, 1_000, 5_000).expect("the node has as much");
    assert!((5_000..=capacity).contains(&more), "{more}");
    // Asking with as much as before would never end.
    assert_eq!(more_room(&executor, capacity, capacity), None);
}

#[nervix_primitives::test]
async fn every_request_waits_for_a_place_of_its_client() {
    let mut replies = readings().lookups().to_vec();
    replies.push(inserted(2));
    let policy = limits(1_000, "1MiB");
    let mut fixture = Fixture::open(replies, &readings(), policy, Executor::default()).await;
    let places = Arc::clone(&fixture.places);

    let other = places.acquire().await;
    {
        let mut verification = fixture
            .emitter
            .verify_entity()
            .expect("the table is not known");
        let waited = timeout(Duration::from_millis(50), &mut verification).await;
        assert!(waited.is_err(), "another request has the only place");
        assert_eq!(fixture.account.requests().len(), 0);
        assert_eq!(fixture.executor.snapshot().data.total_bytes, 0);
        drop(other);
        verification.await.expect("the table takes the values");
    }

    let other = places.acquire().await;
    let rows = two_rows();
    let write = EmitterRowWrite {
        id: EmitterRecordId::new(0),
        key: EmitterRowWriteKey::issue(),
        rows: rows.rows(),
    };
    let mut publish = pin!(fixture.emitter.publish(vec![write]));
    let waited = timeout(Duration::from_millis(50), publish.as_mut()).await;
    assert!(waited.is_err(), "another request has the only place");
    assert_eq!(fixture.account.requests().len(), LOOKUPS);
    assert_eq!(fixture.executor.snapshot().data.total_bytes, 0);
    drop(other);
    assert!(publish.await.into_parts().infrastructure_error.is_none());
}

/// The declaration says that the buffers of a request and of its answers count with the rest the
/// emitter holds, and that none of them is measured by itself.
#[nervix_primitives::test]
async fn what_an_insert_reserves_counts_for_its_emitter_until_the_insert_ends() {
    let mut replies = readings().lookups().to_vec();
    replies.push(ScriptedReply::Silence);
    let node = Executor::default();
    let memory = node.held_memory().open_account();
    let counted = || memory.account().expect("the account was opened");
    let policy = limits(1_000, "1MiB");
    let executor = node.counting_for(&memory);
    let mut fixture = Fixture::open(replies, &readings(), policy, executor).await;
    fixture.verify().await.expect("the table takes the values");
    assert_eq!(counted(), HeldAccount::default());

    let rows = two_rows();
    let write = EmitterRowWrite {
        id: EmitterRecordId::new(0),
        key: EmitterRowWriteKey::issue(),
        rows: rows.rows(),
    };
    {
        let mut publish = pin!(fixture.emitter.publish(vec![write]));
        while fixture.account.requests().len() == LOOKUPS {
            nervix_primitives::task::consume_budget().await;
            let waited = timeout(Duration::from_millis(10), publish.as_mut()).await;
            assert!(waited.is_err(), "nobody answers the insert");
        }
        let on_the_node = node.snapshot().data.total_bytes;
        assert!(on_the_node > 0, "the room for the answer is reserved");
        assert_eq!(counted().total_bytes(), on_the_node);
    }
    assert_eq!(counted(), HeldAccount::default());

    let lines: BTreeSet<_> = fixture
        .host
        .observations()
        .counted_buffers
        .into_keys()
        .collect();
    let entity = EmitterEntityCapabilities::of(SnowflakeTableEmitter::KIND);
    assert_eq!(lines, entity.bounds.measured_buffers());
}

#[nervix_primitives::test]
async fn a_row_the_table_cannot_take_is_refused_without_a_request_for_it() {
    let mut fixture = Fixture::open(
        readings().lookups().to_vec(),
        &readings(),
        limits(1_000, "1MiB"),
        Executor::default(),
    )
    .await;
    let long = "x".repeat(21);
    let rows = rows(&[1, 2, 3], &["one", &long, "three"]);
    let mut preparation = fixture.prepare(&rows).await.expect("the table is there");
    assert_eq!(written_rows(&preparation), [[(0, 0), (0, 2)]]);
    let refused = preparation
        .rejected
        .pop()
        .expect("the second row is refused");
    assert!(preparation.rejected.is_empty());
    assert_eq!((refused.id.batch_index, refused.id.row_index), (0, 1));
    assert_eq!(refused.error.class, RejectedErrorClass::Validation);
    assert_eq!(refused.error.operation, MessageErrorOperation::Values);
    assert_eq!(
        refused.error.message,
        "SNOWFLAKE TABLE VALUES column 'Note': the column takes at most 20 characters"
    );
    let fields: Vec<&FieldPath> = refused.error.fields.iter().collect();
    assert_eq!(fields, [&FieldPath::new("snowflake.Note")]);
    // The table was read for these rows, so its definition is not read twice.
    assert_eq!(fixture.account.requests().len(), LOOKUPS);
}

#[nervix_primitives::test]
async fn no_row_is_refused_by_a_definition_that_was_only_remembered() {
    let long = "x".repeat(21);
    let handed = rows(&[1, 2], &["one", &long]);

    // The table is still the same, so the row is refused.
    let mut fixture = Fixture::checked(readings().lookups().to_vec()).await;
    let preparation = fixture.prepare(&handed).await.expect("the table is there");
    assert_eq!(written_rows(&preparation), [[(0, 0)]]);
    assert_eq!(preparation.rejected.len(), 1);
    assert_eq!(fixture.account.requests().len(), 2 * LOOKUPS);

    // The column was made longer in the meantime.
    let mut longer = readings();
    longer.last_ddl = Some(LAST_DDL + 1);
    longer.columns[1] = ShownColumn::text("Note", 100);
    let mut fixture = Fixture::checked(longer.lookups().to_vec()).await;
    let preparation = fixture.prepare(&handed).await.expect("the table is there");
    assert_eq!(written_rows(&preparation), [[(0, 0), (0, 1)]]);
    assert!(preparation.rejected.is_empty());
    assert_eq!(fixture.account.requests().len(), 2 * LOOKUPS);
}

#[nervix_primitives::test]
async fn rows_that_cannot_be_checked_are_neither_refused_nor_written() {
    use ConnectorOutcome::{Misconfiguration, Transient};

    for (reply, outcome, message) in [
        (
            finished(&FACTS, &[]),
            Misconfiguration,
            "table 'Measurements' does not exist",
        ),
        (
            failed("000603", "XX000"),
            Transient,
            "could not verify table 'Measurements': the statement failed: 000603 (XX000)",
        ),
    ] {
        let policy = limits(1_000, "1MiB");
        let replies = vec![autocommit("true"), reply];
        let mut fixture = Fixture::open(replies, &readings(), policy, Executor::default()).await;
        let prepared = fixture.prepare(&two_rows()).await;
        let failure = Failure(prepared.expect_err("the table is not known"));
        assert_eq!(failure.outcome(), outcome);
        assert_eq!(failure.message(), message);
        assert!(fixture.emitter.needs_resume());
    }
}

#[nervix_primitives::test]
async fn rows_are_divided_by_both_limits_and_the_host_learns_how_often() {
    let batch_of = |ids: &[i64]| readings_batch(ids, &vec!["note"; ids.len()]);
    let handed = HandedRows::of(vec![
        HandedBatch {
            batch: batch_of(&[1, 2, 3]),
            selected_rows: vec![2, 0],
        },
        HandedBatch {
            batch: batch_of(&[4, 5]),
            selected_rows: vec![0, 1],
        },
    ]);
    let mut fixture = Fixture::checked_with(Vec::new(), limits(3, "1MiB")).await;
    let preparation = fixture.prepare(&handed).await.expect("the table is known");
    assert_eq!(
        written_rows(&preparation),
        [vec![(0, 2), (0, 0), (1, 0)], vec![(1, 1)]]
    );
    assert_eq!(fixture.host.observations().subdivisions, 0);

    // The exact size of a request with one of these rows.
    let mut one = Fixture::checked(vec![inserted(1)]).await;
    let key = EmitterRowWriteKey::issue();
    one.publish(&rows(&[1], &["note"]), key).await.delivered();
    let one = one.host.observations().payloads[0].encoded_bytes;

    let mut fixture = Fixture::checked_with(Vec::new(), limits(1_000, &format!("{one}B"))).await;
    let preparation = fixture.prepare(&handed).await.expect("the table is known");
    assert_eq!(
        written_rows(&preparation),
        [[(0, 2)], [(0, 0)], [(1, 0)], [(1, 1)]]
    );
    // Every write begins with all rows that are left, and halves them down to one.
    assert_eq!(fixture.host.observations().subdivisions, 2 + 2 + 1);

    let below = one - 1;
    let mut fixture = Fixture::checked_with(Vec::new(), limits(1_000, &format!("{below}B"))).await;
    let preparation = fixture.prepare(&handed).await.expect("the table is known");
    assert!(preparation.writes.is_empty());
    assert_eq!(preparation.rejected.len(), 4);
    for refused in &preparation.rejected {
        let error = &refused.error;
        assert_eq!(error.class, RejectedErrorClass::Limit);
        assert_eq!(error.operation, MessageErrorOperation::Encode);
        assert_eq!(
            error.message,
            format!(
                "SNOWFLAKE TABLE SQL API statement request of one row measures {one} bytes, above \
                 MAX SIZE {below}B"
            )
        );
    }
}

#[test]
fn a_row_that_one_statement_cannot_take_is_refused_for_the_limit_it_passes() {
    let plan = plan(vec![column("Id", number(19, 0))]);
    let refused = |refusal| {
        let position = EmitterRecordPosition {
            batch_index: 1,
            row_index: 2,
        };
        let occurred_at = Timestamp::from_unix_nanos(3);
        let refused = SnowflakeTableEmitter::rejected(&plan, position, occurred_at, refusal);
        assert_eq!(refused.id, position);
        assert_eq!(refused.error.occurred_at, occurred_at);
        assert_eq!(refused.error.operation, MessageErrorOperation::Publish);
        (refused.error.class, refused.error.message)
    };
    assert_eq!(
        refused(RowRefusal::Elements(200_001)),
        (
            RejectedErrorClass::DestinationLimit,
            "SNOWFLAKE TABLE row holds a list of 200001 elements, above the 200000 that one \
             statement takes"
                .to_owned()
        )
    );
    assert_eq!(
        refused(RowRefusal::Memory(5_000)),
        (
            RejectedErrorClass::Limit,
            "SNOWFLAKE TABLE row takes 5000 bytes of memory to write, above what the node may use \
             for it"
                .to_owned()
        )
    );
}

#[nervix_primitives::test]
async fn a_write_the_node_cannot_encode_is_divided_and_not_retried() {
    let executor = executor_with(200 * 1024 * 1024);
    let policy = limits(1_000, "1MiB");
    let lookups = readings().lookups().to_vec();
    let mut fixture = Fixture::open(lookups, &readings(), policy, executor).await;
    fixture.verify().await.expect("the table takes the values");
    let count = 400_000;
    let ids: Vec<i64> = (0..count).collect();
    let notes = vec!["note"; ids.len()];
    let key = EmitterRowWriteKey::issue();
    let error = fixture.publish(&rows(&ids, &notes), key).await.refused();
    assert_eq!(error.class, RejectedErrorClass::Limit);
    assert_eq!(error.operation, MessageErrorOperation::Publish);
    assert!(
        error
            .message
            .starts_with("SNOWFLAKE TABLE request takes more memory to write than the node may"),
        "{}",
        error.message
    );
    assert!(fixture.inserts(LOOKUPS).is_empty());
    assert!(fixture.host.observations().payloads.is_empty());
}

#[nervix_primitives::test]
async fn a_table_is_read_once_unless_it_is_very_wide() {
    let wide = |columns: usize| {
        let mut shown = Vec::new();
        for column in 0..columns {
            shown.push(ShownColumn::number(
                &format!("Column number {column}"),
                19,
                0,
            ));
        }
        ShownTable::with(shown)
    };
    for (columns, first, second) in [(70, LOOKUPS, LOOKUPS), (1_000, 3 * LOOKUPS, LOOKUPS)] {
        let table = wide(columns);
        let mut replies = Vec::new();
        for _ in 0..4 {
            replies.extend(table.lookups());
        }
        let policy = limits(1_000, "1MiB");
        let mut fixture = Fixture::open(replies, &table, policy, Executor::default()).await;
        fixture.verify().await.expect("the table takes the values");
        let asked = fixture.account.requests().len();
        assert!(asked <= first, "{columns} columns took {asked} requests");
        // What the first check needed is known from then on.
        fixture.emitter.plan = None;
        fixture.verify().await.expect("the table takes the values");
        assert_eq!(fixture.account.requests().len() - asked, second);
    }
}

/// Opens an emitter with `settings` on a node that has a resolver.
async fn open_with(
    account: &TestAccount,
    settings: Settings,
) -> EmitterStartResult<SnowflakeTableEmitter> {
    let config = SnowflakeTableEmitterConfig {
        config: settings.0,
        table: SnowflakeTableName::parse("Measurements").expect("the name is allowed"),
        mapped: mapped(&[("Id", arrow_schema::DataType::Int64)]),
        batch: limits(1_000, "1MiB"),
    };
    let host = FakeEmitterHost::on(Executor::default()).with_dns(account.dns());
    SnowflakeTableEmitter::open(config, host.host()).await
}

#[nervix_primitives::test]
async fn an_emitter_opens_without_asking_snowflake_for_anything() {
    let account = TestAccount::answering(Vec::new()).await;
    let host = format!("https://{MISSING_HOST}");
    for settings in [
        account.settings(),
        account.settings().with("endpoint", host),
    ] {
        let mut emitter = open_with(&account, settings)
            .await
            .expect("the settings describe a client");
        assert!(emitter.needs_resume());
    }
    assert!(account.requests().is_empty());
}

#[nervix_primitives::test]
async fn an_emitter_whose_client_cannot_be_used_says_which_setting_is_wrong() {
    let account = TestAccount::answering(Vec::new()).await;
    let missing = account.file("missing").to_string_lossy().into_owned();
    for (settings, message) in [
        (
            account.settings().with("token_file", missing.clone()),
            "the client's token_file cannot be used: ".to_owned(),
        ),
        (
            account.settings().with("tls_ca_file", missing.clone()),
            format!("failed to read TLS CA certificate '{missing}': "),
        ),
        (
            account.settings().without("warehouse"),
            "the client's warehouse cannot be used: ".to_owned(),
        ),
    ] {
        let failure = open_with(&account, settings)
            .await
            .err()
            .expect("the client cannot be used");
        let connector = "SNOWFLAKE";
        assert_eq!(
            *failure.current_context(),
            EmitterOpenError::InvalidConfiguration { connector }
        );
        let shown = failure.frames().find_map(|frame| match frame.kind() {
            FrameKind::Attachment(AttachmentKind::Printable(message)) => Some(message.to_string()),
            _ => None,
        });
        let shown = shown.expect("the host is told what is wrong");
        assert!(shown.starts_with(&message), "{shown}");
        assert_shows_no_secret(&shown);
    }
}

#[nervix_primitives::test]
async fn an_emitter_needs_the_resolver_of_its_node() {
    let account = TestAccount::answering(Vec::new()).await;
    let config = SnowflakeTableEmitterConfig {
        config: account.settings().0,
        table: SnowflakeTableName::parse("Measurements").expect("the name is allowed"),
        mapped: mapped(&[("Id", arrow_schema::DataType::Int64)]),
        batch: limits(1_000, "1MiB"),
    };
    let host = FakeEmitterHost::on(Executor::default()).host();
    let failure = SnowflakeTableEmitter::open(config, host)
        .await
        .err()
        .expect("the node has no resolver");
    let connector = "SNOWFLAKE";
    assert_eq!(
        *failure.current_context(),
        EmitterOpenError::Initialize { connector }
    );
    assert!(matches!(
        failure.downcast_ref::<HostServiceError>(),
        Some(HostServiceError::DnsNotInstalled)
    ));
}
