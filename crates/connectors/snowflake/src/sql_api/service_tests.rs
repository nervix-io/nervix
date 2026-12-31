//! Outside the layer order: the exchanges with a scripted peer, those that fail included.

use std::time::Duration;

use nervix_connector::DeadlineElapsed;
use nervix_dns::DnsLookupFailure;
use nervix_execution::{DataKind, INLINE_JOB_BYTES};
use nervix_primitives::net::TcpListener;
use nervix_test_environment::snowflake::ScriptedReply;
use serde_json::json;

use super::*;
use crate::{
    sql_api::{Contradiction, Text},
    test_account::{
        Cells, HANDLE, MISSING_HOST, OTHER_HOST, Settings, TOKEN, TestAccount, cancelling, cells,
        failed, finished, refused, result, running,
    },
    test_allocations::allocated,
};

/// Every cell of a result.
#[derive(Debug, PartialEq, Eq)]
struct Table(Vec<Cells>);

impl Table {
    fn take(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        rows.read(|cells| {
            let mut row = Vec::with_capacity(cells.len());
            for cell in cells {
                row.push(cell.as_ref().map(|Text(text)| text.clone().into_owned()));
            }
            self.0.push(row);
        })
    }
}

impl StatementOutput for Table {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        let mut table = Self(Vec::new());
        table.take(result.first_rows())?;
        Ok(table)
    }

    fn read_part(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        self.take(rows)
    }

    fn held_bytes(&self) -> u64 {
        let mut held = 0;
        for row in &self.0 {
            held += std::mem::size_of_val(row);
            for cell in row {
                held += std::mem::size_of_val(cell) + cell.as_ref().map_or(0, String::len);
            }
        }
        held.arch_into()
    }
}

fn handle() -> StatementHandle {
    StatementHandle::parse(HANDLE).expect("the handle is one")
}

fn submission(submission: Submission) -> StatementQuestion {
    StatementQuestion::Submission {
        id: Uuid::from_u128(7),
        submission,
        body: Bytes::from_static(br#"{"statement":"SELECT 1"}"#),
    }
}

async fn room(executor: &Executor, bytes: u64) -> AnswerRoom {
    let charge = executor
        .reserve(DataKind::Emitting, bytes)
        .await
        .expect("the node has the room");
    AnswerRoom::new(charge)
}

/// What one submission gave, under settings that a test may have changed.
async fn submitted(
    account: &TestAccount,
    settings: &Settings,
) -> error_stack::Result<StatementNews<Table>, RequestError> {
    let executor = Executor::default();
    let api = account.api(settings, &executor);
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());
    api.ask(&submission(Submission::First), &mut room, &mut time)
        .await
}

fn failure(news: error_stack::Result<StatementNews<Table>, RequestError>) -> Report<RequestError> {
    let failure = news.expect_err("the exchange fails");
    let shown = format!("{failure:?}\n{failure:#}");
    // Neither what a message of Snowflake may hold, nor the address of the request.
    for hidden in [
        TOKEN,
        "secret-of-a-row",
        "secret-of-a-request",
        "https://localhost",
        "/api/",
    ] {
        assert!(!shown.contains(hidden), "{shown}");
    }
    failure
}

#[nervix_primitives::test]
async fn a_result_is_read_with_all_of_its_parts() {
    let first = vec![cells(&["1", "one"]), vec![Some("2".to_owned()), None]];
    let answer = result(&["ID", "NAME"], &first, &[1, 2]);
    let part = |rows: &[Cells]| ScriptedReply::json(StatusCode::OK, json!({"data": rows}));
    let second = vec![cells(&["3", "three"])];
    let third = vec![cells(&["4", "four"]), cells(&["5", "five"])];
    let account = TestAccount::answering(vec![
        ScriptedReply::json(StatusCode::OK, answer),
        part(&second),
        part(&third),
    ])
    .await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    // The room starts with nothing and grows by what each answer takes.
    let mut room = room(&executor, 1).await;
    let mut time = AttemptTime::start(settings.timeout());
    let question = submission(Submission::First);
    let news = api
        .ask::<Table>(&question, &mut room, &mut time)
        .await
        .expect("the peer answers");
    let StatementNews::Finished(statement) = news else {
        panic!("the statement finished: {news:?}");
    };
    assert_eq!(statement.handle().as_str(), HANDLE);
    let table = api
        .complete(statement, &mut room, &mut time)
        .await
        .expect("every part arrives");
    assert_eq!(table.0, [first, second, third].concat());
    assert!(room.kept_bytes() >= table.held_bytes());

    let mut addresses = Vec::new();
    for request in account.requests() {
        assert!(request.has_authorization);
        assert_eq!(
            request.token_type.as_deref(),
            Some("PROGRAMMATIC_ACCESS_TOKEN")
        );
        let version = env!("CARGO_PKG_VERSION");
        assert_eq!(request.user_agent, Some(format!("nervix/{version}")));
        addresses.push((request.method, request.path, request.query));
    }
    let of_statement = format!("/api/v2/statements/{HANDLE}");
    let submitted = "requestId=00000000-0000-0000-0000-000000000007&async=true";
    assert_eq!(
        addresses,
        [
            ("POST", "/api/v2/statements", submitted),
            ("GET", of_statement.as_str(), "partition=1"),
            ("GET", of_statement.as_str(), "partition=2"),
        ]
        .map(|(method, path, query)| (
            method.to_owned(),
            path.to_owned(),
            Some(query.to_owned())
        ))
    );
}

/// An answer with `body`, compressed as Snowflake compresses the later parts of a result.
fn compressed(body: &[u8]) -> ScriptedReply {
    use std::io::Write as _;

    let mut packed = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    packed.write_all(body).expect("a list takes every byte");
    ScriptedReply::Raw {
        status: StatusCode::OK,
        headers: vec![
            ("Content-Type".to_owned(), "application/json".to_owned()),
            ("Content-Encoding".to_owned(), "gzip".to_owned()),
        ],
        body: packed.finish().expect("a list takes every byte"),
    }
}

#[nervix_primitives::test]
async fn a_compressed_part_is_read_like_any_other() {
    let rows = vec![cells(&["2"])];
    let part = compressed(json!({"data": rows}).to_string().as_bytes());
    let answer = result(&["ID"], &[cells(&["1"])], &[1]);
    let account =
        TestAccount::answering(vec![ScriptedReply::json(StatusCode::OK, answer), part]).await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());
    let news = api
        .ask::<Table>(&submission(Submission::First), &mut room, &mut time)
        .await
        .expect("the peer answers");
    let StatementNews::Finished(statement) = news else {
        panic!("the statement finished: {news:?}");
    };
    let table = api
        .complete(statement, &mut room, &mut time)
        .await
        .expect("the part arrives");
    assert_eq!(table.0, [cells(&["1"]), cells(&["2"])]);
}

#[nervix_primitives::test]
async fn a_repeated_submission_says_so_and_changes_nothing_else() {
    let account = TestAccount::answering(vec![running(), running()]).await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());
    for sent in [Submission::First, Submission::Again] {
        let news = api
            .ask::<Table>(&submission(sent), &mut room, &mut time)
            .await
            .expect("the peer answers");
        assert!(
            matches!(&news, StatementNews::Running(running) if *running == handle()),
            "{news:?}"
        );
    }
    let [first, again] = &account.requests()[..] else {
        panic!("two requests were made");
    };
    let sent = "requestId=00000000-0000-0000-0000-000000000007&async=true";
    assert_eq!(first.query.as_deref(), Some(sent));
    assert_eq!(again.query, Some(format!("{sent}&retry=true")));
    assert_eq!(first.body, again.body);
}

#[nervix_primitives::test]
async fn the_state_of_a_statement_is_asked_and_its_end_requested_by_its_handle() {
    let account = TestAccount::answering(vec![
        failed("100072", "22000"),
        refused(StatusCode::NOT_FOUND, Some("090105")),
        cancelling(),
        failed("000709", "02000"),
    ])
    .await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());
    let status = StatementQuestion::Status(handle());
    let news = api.ask::<Table>(&status, &mut room, &mut time).await;
    let Ok(StatementNews::Failed(codes)) = news else {
        panic!("the statement failed: {news:?}");
    };
    assert_eq!(codes.to_string(), "100072 (22000)");
    let news = api.ask::<Table>(&status, &mut room, &mut time).await;
    assert!(matches!(news, Ok(StatementNews::Unknown)), "{news:?}");

    let asked = api.cancel(&handle(), &mut room, &mut time).await;
    assert!(
        matches!(asked, Ok(CancellationAnswer::Requested)),
        "{asked:?}"
    );
    let asked = api.cancel(&handle(), &mut room, &mut time).await;
    assert!(
        matches!(asked, Ok(CancellationAnswer::Refused(_))),
        "{asked:?}"
    );
    let mut addresses = Vec::new();
    for request in account.requests() {
        assert!(request.body.is_empty());
        addresses.push((request.method, request.path));
    }
    let of_statement = format!("/api/v2/statements/{HANDLE}");
    let status = ("GET".to_owned(), of_statement.clone());
    let cancel = ("POST".to_owned(), format!("{of_statement}/cancel"));
    assert_eq!(addresses, [status.clone(), status, cancel.clone(), cancel]);
}

#[nervix_primitives::test]
async fn a_request_that_reached_no_server_was_not_sent() {
    let account = TestAccount::answering(vec![running()]).await;
    let settings = account.settings();
    let port = account.origin().port().expect("the peer has a port");

    // Nothing listens there any more.
    let closed = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let gone = closed.local_addr().expect("the listener has an address");
    drop(closed);
    let settings_gone = settings
        .clone()
        .with("endpoint", format!("https://localhost:{}", gone.port()));
    let failure_gone = failure(submitted(&account, &settings_gone).await);
    assert_eq!(*failure_gone.current_context(), RequestError::NotSent);

    // The certificate names another host than the one the client asks for.
    let settings_other = settings
        .clone()
        .with("endpoint", format!("https://{OTHER_HOST}:{port}"));
    let failure_other = failure(submitted(&account, &settings_other).await);
    assert_eq!(*failure_other.current_context(), RequestError::NotSent);
    let shown = format!("{failure_other:#}");
    assert!(shown.contains("certificate"), "{shown}");

    // The client was given no trust root for the peer's certificate.
    let failure_untrusted =
        failure(submitted(&account, &settings.clone().without("tls_ca_file")).await);
    assert_eq!(*failure_untrusted.current_context(), RequestError::NotSent);
    let shown = format!("{failure_untrusted:#}");
    assert!(shown.contains("certificate"), "{shown}");

    // The name cannot be resolved, which is told as the resolver tells it.
    let settings_missing = settings.with("endpoint", format!("https://{MISSING_HOST}:{port}"));
    let failure_missing = failure(submitted(&account, &settings_missing).await);
    assert_eq!(*failure_missing.current_context(), RequestError::NotSent);
    let lookup = failure_missing
        .downcast_ref::<DnsLookupError>()
        .expect("the lookup's own failure is beneath");
    assert_eq!(lookup.name(), MISSING_HOST);
    assert_eq!(lookup.failure(), DnsLookupFailure::NameNotFound);

    assert!(account.requests().is_empty());
}

#[nervix_primitives::test]
async fn a_connection_that_is_never_made_ends_at_its_own_deadline() {
    let account = TestAccount::answering(Vec::new()).await;
    // It accepts connections into its queue and never speaks TLS.
    let silent = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback port is available");
    let address = silent.local_addr().expect("the listener has an address");
    let settings = account
        .settings()
        .with("endpoint", format!("https://localhost:{}", address.port()))
        .with("connect_timeout_ms", "50");
    let failure = failure(submitted(&account, &settings).await);
    assert_eq!(*failure.current_context(), RequestError::NotSent);
    let elapsed = failure
        .downcast_ref::<DeadlineElapsed>()
        .expect("the deadline that passed is beneath");
    assert_eq!(
        elapsed.to_string(),
        "connecting did not finish within connect_timeout_ms 50ms"
    );
}

#[nervix_primitives::test]
async fn an_answer_that_breaks_off_leaves_the_outcome_open() {
    let account = TestAccount::answering(vec![
        ScriptedReply::Disconnect,
        ScriptedReply::TruncatedBody {
            status: StatusCode::OK,
            advertised_length: 1_000,
            partial_bytes: br#"{"code":"090001""#.to_vec(),
        },
    ])
    .await;
    let settings = account.settings();
    for _ in 0..2 {
        let failure = failure(submitted(&account, &settings).await);
        assert_eq!(*failure.current_context(), RequestError::Interrupted);
    }
}

#[nervix_primitives::test]
async fn an_attempt_waits_for_an_answer_no_longer_than_it_may() {
    let account = TestAccount::answering(vec![
        ScriptedReply::Silence,
        ScriptedReply::StalledBody {
            status: StatusCode::OK,
            advertised_length: 1_000,
            partial_bytes: br#"{"code":"090001""#.to_vec(),
        },
    ])
    .await;
    let settings = account.settings().with("timeout_ms", "200");
    for _ in 0..2 {
        let failure = failure(submitted(&account, &settings).await);
        assert_eq!(*failure.current_context(), RequestError::OutOfTime);
        let elapsed = failure
            .downcast_ref::<DeadlineElapsed>()
            .expect("the deadline that passed is beneath");
        assert_eq!(
            elapsed.to_string(),
            "submitting the statement did not finish within timeout_ms 200ms"
        );
    }
}

#[nervix_primitives::test]
async fn an_answer_without_an_outcome_says_what_is_wrong_with_it() {
    let moved = |status| ScriptedReply::Raw {
        status,
        headers: vec![(
            "Location".to_owned(),
            "https://elsewhere.nervix.test/".to_owned(),
        )],
        body: Vec::new(),
    };
    let html = ScriptedReply::Raw {
        status: StatusCode::OK,
        headers: vec![("Content-Type".to_owned(), "text/html".to_owned())],
        body: b"<html>secret-of-a-request</html>".to_vec(),
    };
    let account = TestAccount::answering(vec![
        moved(StatusCode::FOUND),
        moved(StatusCode::TEMPORARY_REDIRECT),
        refused(StatusCode::UNAUTHORIZED, Some("390303")),
        refused(StatusCode::SERVICE_UNAVAILABLE, None),
        html,
        finished(&[], &[]),
    ])
    .await;
    let settings = account.settings();
    let mut said = Vec::new();
    for _ in 0..6 {
        let failure = failure(submitted(&account, &settings).await);
        assert_eq!(*failure.current_context(), RequestError::NoOutcome);
        let answer = failure
            .downcast_ref::<AnswerError>()
            .expect("what is wrong with the answer is beneath");
        said.push(answer.clone());
        assert!(failure.downcast_ref::<BackoffHint>().is_none());
    }
    let undocumented = |status| AnswerError::Undocumented { status };
    assert_eq!(said[0], undocumented(StatusCode::FOUND));
    assert_eq!(said[1], undocumented(StatusCode::TEMPORARY_REDIRECT));
    assert_eq!(
        said[2].to_string(),
        "the request was refused: HTTP status 401 Unauthorized, 390303"
    );
    assert_eq!(
        said[3].to_string(),
        "the request was not processed: HTTP status 503 Service Unavailable, no code"
    );
    assert!(matches!(said[4], AnswerError::Malformed { line: 1, .. }));
    assert_eq!(
        said[5],
        AnswerError::Contradictory(Contradiction::NoDescription)
    );
    // A redirect is an answer like any other, so the credential went to this origin alone.
    assert_eq!(account.requests().len(), 6);
}

#[nervix_primitives::test]
async fn a_server_that_asks_for_a_pause_is_heard() {
    let paused = |status| {
        ScriptedReply::json_with_headers(
            status,
            vec![("Retry-After".to_owned(), "7".to_owned())],
            json!({"code": "390505"}),
        )
    };
    let account = TestAccount::answering(vec![
        paused(StatusCode::TOO_MANY_REQUESTS),
        paused(StatusCode::SERVICE_UNAVAILABLE),
        // Only these two statuses ask a client to slow down.
        paused(StatusCode::INTERNAL_SERVER_ERROR),
    ])
    .await;
    let settings = account.settings();
    let mut pauses = Vec::new();
    for _ in 0..3 {
        let failure = failure(submitted(&account, &settings).await);
        pauses.push(
            failure
                .downcast_ref::<BackoffHint>()
                .map(BackoffHint::delay),
        );
    }
    let seven = Some(Duration::from_secs(7));
    assert_eq!(pauses, [seven, seven, None]);
}

#[nervix_primitives::test]
async fn an_answer_longer_than_any_statement_needs_is_not_read() {
    let beyond = usize::try_from(SNOWFLAKE_ANSWER_BYTES).expect("the bound fits") + 1;
    let blank = vec![b' '; beyond];
    // The compressed one is a few kilobytes long and only turns out to be too long as it is read.
    let unannounced = compressed(&blank);
    let announced = ScriptedReply::Raw {
        status: StatusCode::OK,
        headers: Vec::new(),
        body: blank,
    };
    for long in [announced, unannounced] {
        let account = TestAccount::answering(vec![long]).await;
        let failure = failure(submitted(&account, &account.settings()).await);
        assert_eq!(
            *failure.current_context(),
            RequestError::Oversized {
                limit: SNOWFLAKE_ANSWER_BYTES
            }
        );
    }
}

#[nervix_primitives::test]
async fn an_answer_says_how_much_room_it_takes_instead_of_waiting_for_it() {
    let rows = vec![cells(&["x".repeat(3_000).as_str()]); 100];
    let answer = result(&["TEXT"], &rows, &[]);
    let length: u64 = answer.to_string().len().arch_into();
    let account = TestAccount::answering(vec![
        ScriptedReply::json(StatusCode::OK, answer.clone()),
        ScriptedReply::json(StatusCode::OK, answer),
    ])
    .await;
    let settings = account.settings();
    let executor = Executor::default();
    let api = account.api(&settings, &executor);
    let capacity = executor.budget_capacity(DataKind::Emitting);
    let small = INLINE_JOB_BYTES;
    // Everything but the first room of the answer is in use.
    let others = executor
        .reserve(DataKind::Emitting, capacity - small)
        .await
        .expect("the node is empty");
    let mut time = AttemptTime::start(settings.timeout());
    let question = submission(Submission::First);
    let mut first = room(&executor, small).await;
    let refused = failure(api.ask(&question, &mut first, &mut time).await);
    let RequestError::NoRoom { needed } = *refused.current_context() else {
        panic!("the answer does not fit: {refused:?}");
    };
    assert!(needed <= length * ROOM_PER_ANSWER_BYTE, "{needed}");
    assert!(needed > small, "{needed}");
    // The room came back whole, so the caller gives back all it was given.
    assert_eq!(first.next.bytes(), small);
    drop(first);
    drop(others);

    let mut second = room(&executor, length * ROOM_PER_ANSWER_BYTE).await;
    let news = api
        .ask::<Table>(&question, &mut second, &mut time)
        .await
        .expect("the answer fits");
    let StatementNews::Finished(statement) = news else {
        panic!("the statement finished: {news:?}");
    };
    assert_eq!(statement.output.0, rows);
}

#[nervix_primitives::test]
async fn a_room_covers_what_is_kept_beside_what_it_lends() {
    let executor = Executor::default();
    let mut room = room(&executor, 100).await;
    room.keep(0).expect("nothing takes no room");
    assert_eq!(room.kept_bytes(), 0);
    room.keep(60).expect("the room has it");
    assert_eq!((room.kept_bytes(), room.next.bytes()), (60, 40));
    // The kept part grows by what is missing, and takes more from the node where it has to.
    room.keep(130).expect("the node has it");
    assert_eq!((room.kept_bytes(), room.next.bytes()), (130, 0));
    room.keep(20).expect("less is covered already");
    assert_eq!(room.kept_bytes(), 130);
    let lent = room.lend();
    assert_eq!(lent.bytes(), 0);
    room.give_back(lent);
    room.hold(5).expect("the node has it");
    assert_eq!(room.next.bytes(), 5 * ROOM_PER_ANSWER_BYTE);
}

/// Keeps nothing of a result, whose every cell it reads.
#[derive(Debug)]
struct Unkept;

impl StatementOutput for Unkept {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        result.first_rows().read(|_| {})?;
        Ok(Self)
    }

    fn read_part(&mut self, rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        rows.read(|_| {})
    }

    fn held_bytes(&self) -> u64 {
        0
    }
}

/// An answer whose members take the most memory for their length.
struct DenseAnswer {
    /// What it is made of, for a test that fails.
    named: String,
    columns: usize,
    text: String,
}

impl DenseAnswer {
    /// The result with `count` columns that are all `column`, in these parts and rows.
    fn of(column: &str, count: usize, parts: &str, stated: usize, rows: &str) -> Self {
        let columns = repeated(column, count);
        let text = format!(
            r#"{{"statementHandle":"a","resultSetMetaData":{{"format":"jsonv2","numRows":{stated},"rowType":[{columns}],"partitionInfo":[{parts}]}},"data":[{rows}]}}"#
        );
        Self {
            named: format!("{count} columns {column}, {stated} rows"),
            columns: count,
            text,
        }
    }

    /// The buffers that the list of columns had left and given back before its last move, which a
    /// count of all allocations still holds against it.
    fn given_back(&self) -> u64 {
        // The list starts with room for four columns and doubles.
        let mut given_back = 0;
        let mut room = 4;
        while room * 4 <= self.columns.next_power_of_two() {
            given_back += room * std::mem::size_of::<Text<'_>>();
            room *= 2;
        }
        given_back.arch_into()
    }
}

/// `count` items of a JSON list.
fn repeated(item: &str, count: usize) -> String {
    vec![item; count].join(",")
}

#[test]
fn reading_an_answer_takes_no_more_than_the_room_for_its_length() {
    let (column, escaped_column) = (r#"{"name":""}"#, r#"{"name":"\n"}"#);
    let one_part = |rows: usize| format!(r#"{{"rowCount":{rows}}}"#);
    let mut answers = Vec::new();
    // The shortest members there are, in lists that have just grown and in full ones.
    for count in [0, 1, 4, 5, 8, 9, 1_000, 1_025, 100_000] {
        let parts = repeated(r#"{"rowCount":0}"#, count);
        answers.push(DenseAnswer::of(column, 1, &parts, 0, ""));
    }
    for count in [1, 4, 5, 8, 9, 16, 17, 32, 33, 64] {
        answers.push(DenseAnswer::of(column, count, "", 0, ""));
        answers.push(DenseAnswer::of(escaped_column, count, "", 0, ""));
    }
    for (columns, rows) in [(1, 1), (1, 10_000), (33, 1), (64, 1), (64, 1_000)] {
        for cell in ["null", r#""""#, r#""\n""#] {
            let row = format!("[{}]", repeated(cell, columns));
            answers.push(DenseAnswer::of(
                column,
                columns,
                &one_part(rows),
                rows,
                &repeated(&row, rows),
            ));
        }
    }
    // An escape makes the decoder copy the whole text it is in.
    for length in [1, 100, 1_000_000] {
        let row = format!(r#"["{}\n"]"#, "a".repeat(length));
        answers.push(DenseAnswer::of(column, 1, &one_part(1), 1, &row));
    }
    for answer in answers {
        let body = answer.text.as_bytes();
        let (counted, news) =
            allocated(|| StatementNews::<Unkept>::read(Question::Submission, StatusCode::OK, body));
        assert!(
            matches!(news, Ok(StatementNews::Finished(_))),
            "{}: {news:?}",
            answer.named
        );
        let length: u64 = body.len().arch_into();
        let taken = length + counted - answer.given_back();
        let room = AnswerRoom::for_answer(length);
        assert!(
            taken <= room,
            "{}: an answer of {length} bytes takes {taken}, more than its room of {room}",
            answer.named
        );
    }
}

#[nervix_primitives::test]
async fn key_pair_signs_fresh_jwt_across_pages_retries_status_and_cancel_even_after_expiry() {
    use nervix_primitives::sync::atomic::{AtomicI64, AtomicU64, Ordering};

    let t0_secs: u64 = 1_796_515_200;
    let server_clock = Arc::new(AtomicU64::new(t0_secs));
    let client_clock = Arc::new(AtomicI64::new(
        i64::try_from(t0_secs * 1_000).expect("fits i64"),
    ));

    let first = vec![cells(&["1", "one"])];
    let second = vec![cells(&["2", "two"])];
    let answer = result(&["ID", "NAME"], &first, &[1]);
    let part = ScriptedReply::json(StatusCode::OK, json!({"data": second}));

    // 1. Submit (running), 2. Status (finished with 1 further part), 3. Further part (after JWT
    //    from t0 expired!), 4. Cancel, 5. Retry submit after Disconnect and another expiry window.
    let (account, key_pair) = TestAccount::answering_key_pair(
        vec![
            running(),
            ScriptedReply::json(StatusCode::OK, answer),
            part,
            cancelling(),
            ScriptedReply::Disconnect,
            running(),
        ],
        Arc::clone(&server_clock),
    )
    .await;
    let settings = account.key_pair_settings();
    let executor = Executor::default();
    let api = account
        .api(&settings, &executor)
        .with_test_clock(Arc::clone(&client_clock));
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());

    // Submit at t0.
    let news = api
        .ask::<Table>(&submission(Submission::First), &mut room, &mut time)
        .await
        .expect("submit succeeds with valid KEYPAIR_JWT");
    assert!(matches!(news, StatementNews::Running(_)));

    // Advance 30s -> Status succeeds with fresh JWT.
    let t1_secs = t0_secs + 30;
    server_clock.store(t1_secs, Ordering::Relaxed);
    client_clock.store(
        i64::try_from(t1_secs * 1_000).expect("i64"),
        Ordering::Relaxed,
    );
    let news = api
        .ask::<Table>(&StatementQuestion::Status(handle()), &mut room, &mut time)
        .await
        .expect("status succeeds with refreshed JWT");
    let StatementNews::Finished(statement) = news else {
        panic!("expected finished statement: {news:?}");
    };

    // Advance 90s past t1 (so both t0 and t1 JWTs are strictly expired!) -> reading further part
    // signs a fresh valid JWT on demand.
    let t2_secs = t1_secs + 90;
    server_clock.store(t2_secs, Ordering::Relaxed);
    client_clock.store(
        i64::try_from(t2_secs * 1_000).expect("i64"),
        Ordering::Relaxed,
    );
    let table = api
        .complete(statement, &mut room, &mut time)
        .await
        .expect("further result part signs fresh JWT after previous token expired");
    assert_eq!(table.0, [first, second].concat());

    // Cancel also signs a fresh KEYPAIR_JWT.
    let t3_secs = t2_secs + 75;
    server_clock.store(t3_secs, Ordering::Relaxed);
    client_clock.store(
        i64::try_from(t3_secs * 1_000).expect("i64"),
        Ordering::Relaxed,
    );
    let cancelled = api
        .cancel(&handle(), &mut room, &mut time)
        .await
        .expect("cancel succeeds with KEYPAIR_JWT");
    assert!(matches!(cancelled, CancellationAnswer::Requested));

    // Retry after disconnect and expiry preserves requestId and body while refreshing JWT.
    let first_attempt = api
        .ask::<Table>(&submission(Submission::First), &mut room, &mut time)
        .await
        .expect_err("disconnect fails attempt");
    assert_eq!(*first_attempt.current_context(), RequestError::Interrupted);

    let t4_secs = t3_secs + 120;
    server_clock.store(t4_secs, Ordering::Relaxed);
    client_clock.store(
        i64::try_from(t4_secs * 1_000).expect("i64"),
        Ordering::Relaxed,
    );
    let retry_news = api
        .ask::<Table>(&submission(Submission::Again), &mut room, &mut time)
        .await
        .expect("retry succeeds with fresh KEYPAIR_JWT");
    assert!(matches!(retry_news, StatementNews::Running(_)));

    let requests = account.requests();
    assert_eq!(requests.len(), 6);
    let expected_iats = [t0_secs, t1_secs, t2_secs, t3_secs, t3_secs, t4_secs];
    for (req, expected_iat) in requests.iter().zip(expected_iats) {
        assert!(req.has_authorization);
        assert_eq!(req.token_type.as_deref(), Some("KEYPAIR_JWT"));
        let jwt = req
            .verified_jwt
            .as_ref()
            .expect("independent AWS-LC verifier checked signature");
        assert_eq!(jwt.algorithm, "RS256");
        assert_eq!(jwt.subject, "EXAMPLE-TEST.DEVICE_WRITER");
        assert_eq!(jwt.fingerprint, key_pair.fingerprint);
        assert_eq!(
            jwt.issuer,
            format!("EXAMPLE-TEST.DEVICE_WRITER.SHA256:{}", key_pair.fingerprint)
        );
        assert_eq!(jwt.issued_at, expected_iat);
        assert_eq!(jwt.expires_at, expected_iat + 60);
    }
    // Verify retry preserved requestId and body exactly.
    let sent = "requestId=00000000-0000-0000-0000-000000000007&async=true";
    assert_eq!(requests[4].query.as_deref(), Some(sent));
    assert_eq!(requests[5].query, Some(format!("{sent}&retry=true")));
    assert_eq!(requests[4].body, requests[5].body);
}

#[nervix_primitives::test]
async fn key_pair_clock_error_fails_before_sending_without_leaking_secrets() {
    use nervix_primitives::sync::atomic::{AtomicI64, AtomicU64};

    let server_clock = Arc::new(AtomicU64::new(1_796_515_200));
    let (account, key_pair) = TestAccount::answering_key_pair(vec![running()], server_clock).await;
    let settings = account.key_pair_settings();
    let executor = Executor::default();
    // Pre-epoch node clock triggers typed local clock failure before any HTTP request is sent.
    let pre_epoch_clock = Arc::new(AtomicI64::new(-10_000));
    let api = account
        .api(&settings, &executor)
        .with_test_clock(pre_epoch_clock);
    let mut room = room(&executor, INLINE_JOB_BYTES).await;
    let mut time = AttemptTime::start(settings.timeout());
    let err = api
        .ask::<Table>(&submission(Submission::First), &mut room, &mut time)
        .await
        .expect_err("pre-epoch clock must fail signing");
    assert_eq!(*err.current_context(), RequestError::NotSigned);
    assert!(account.requests().is_empty());
    let rendered = format!("{err:#}\n{err:?}");
    assert!(!rendered.contains(&key_pair.private_key_pem), "{rendered}");
    assert!(!rendered.contains("BEGIN PRIVATE KEY"), "{rendered}");
}
