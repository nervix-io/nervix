//! Outside the layer order: which request follows which answer, up to the end of an attempt.

use bytes::Bytes;
use http::StatusCode;
use nervix_connector::DeadlineElapsed;
use nervix_execution::{DataKind, Executor, INLINE_JOB_BYTES};
use nervix_primitives::time::Instant;
use nervix_test_environment::snowflake::ScriptedReply;
use uuid::Uuid;

use super::*;
use crate::{
    sql_api::{AnswerError, Contradiction, ResultRows, StatementResult, Submission},
    test_account::{
        HANDLE, Settings, TestAccount, cancelling, cells, failed, failed_as_finished, finished,
        inserted, refused, running,
    },
};

/// The number an insert states.
#[derive(Debug, PartialEq, Eq)]
struct Count(u64);

impl StatementOutput for Count {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        result.inserted_rows().map(Self)
    }

    fn read_part(&mut self, _rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        Err(Report::new(AnswerError::Contradictory(Contradiction::Part)))
    }

    fn held_bytes(&self) -> u64 {
        0
    }
}

/// One attempt at a statement.
struct Attempt {
    end: error_stack::Result<StatementEnd<Count>, RequestError>,
    known: Option<StatementHandle>,
    /// The method and the end of the address of each request.
    requests: Vec<String>,
    took: Duration,
}

fn submission() -> StatementQuestion {
    StatementQuestion::Submission {
        id: Uuid::from_u128(7),
        submission: Submission::First,
        body: Bytes::from_static(b"{}"),
    }
}

/// Runs a statement against an account that gives `replies`, with the time `timeout` for it.
async fn attempt(replies: Vec<ScriptedReply>, timeout: &str) -> Attempt {
    attempt_with(replies, "timeout_ms", timeout).await
}

/// Runs a statement against an account that gives `replies`, for a client whose `key` is `value`.
async fn attempt_with(replies: Vec<ScriptedReply>, key: &str, value: &str) -> Attempt {
    let account = TestAccount::answering(replies).await;
    let settings = account.settings().with(key, value);
    let executor = Executor::default();
    let client = account.open(&settings, &executor);
    let charge = executor
        .reserve(DataKind::Emitting, INLINE_JOB_BYTES)
        .await
        .expect("the node has the room");
    let mut room = AnswerRoom::new(charge);
    let mut known = None;
    let started = Instant::now();
    let end = client
        .statements
        .run(submission(), &mut known, &mut room)
        .await;
    Attempt {
        end,
        known,
        requests: requests(&account),
        took: started.elapsed(),
    }
}

fn requests(account: &TestAccount) -> Vec<String> {
    let mut requests = Vec::new();
    for request in account.requests() {
        let path = request.path.trim_start_matches("/api/v2/statements");
        requests.push(format!("{} {path}", request.method));
    }
    requests
}

fn handle() -> Option<StatementHandle> {
    StatementHandle::parse(HANDLE)
}

#[nervix_primitives::test]
async fn a_statement_is_asked_about_until_it_has_ended() {
    let attempt = attempt(vec![running(), running(), running(), inserted(2)], "30000").await;
    assert!(
        matches!(attempt.end, Ok(StatementEnd::Finished(Count(2)))),
        "{:?}",
        attempt.end
    );
    assert_eq!(attempt.known, handle());
    let status = format!("GET /{HANDLE}");
    assert_eq!(
        attempt.requests,
        ["POST ", status.as_str(), status.as_str(), status.as_str()]
    );
}

#[nervix_primitives::test]
async fn a_running_statement_is_asked_about_no_faster_than_its_client_says() {
    let replies = vec![running(), running(), inserted(2)];
    let attempt = attempt_with(replies, "status_interval_ms", "200").await;
    assert!(
        matches!(attempt.end, Ok(StatementEnd::Finished(Count(2)))),
        "{:?}",
        attempt.end
    );
    assert_eq!(attempt.requests.len(), 3);
    // One pause lies before each question about the statement.
    let pauses = Duration::from_millis(2 * 200);
    assert!(attempt.took >= pauses, "{:?}", attempt.took);
}

#[nervix_primitives::test]
async fn a_statement_that_fails_ends_its_attempt() {
    let attempt = attempt(vec![running(), failed("100072", "22000")], "30000").await;
    let Ok(StatementEnd::Failed(codes)) = attempt.end else {
        panic!("the statement failed: {:?}", attempt.end);
    };
    assert_eq!(codes.to_string(), "100072 (22000)");
}

#[nervix_primitives::test]
async fn a_statement_snowflake_forgot_is_not_asked_about_again() {
    let forgotten = refused(StatusCode::NOT_FOUND, Some("090105"));
    let attempt = attempt(vec![running(), forgotten], "30000").await;
    assert!(
        matches!(attempt.end, Ok(StatementEnd::Unknown)),
        "{:?}",
        attempt.end
    );
    assert_eq!(attempt.known, None);
}

#[nervix_primitives::test]
async fn a_failed_status_read_keeps_the_handle_for_the_next_attempt() {
    let attempt = attempt(vec![running(), ScriptedReply::Disconnect], "30000").await;
    let failure = attempt.end.expect_err("the status is not known");
    assert_eq!(*failure.current_context(), RequestError::Interrupted);
    assert_eq!(attempt.known, handle());
}

/// Snowflake has the statement that an answer names, whatever else the answer leaves open.
#[nervix_primitives::test]
async fn an_answer_that_settles_nothing_still_names_its_statement() {
    let uncounted = || finished(&["number of rows inserted"], &[cells(&["two"])]);
    for replies in [
        vec![failed_as_finished("100072", "22000")],
        vec![running(), failed_as_finished("100072", "22000")],
        vec![uncounted()],
        vec![running(), uncounted()],
    ] {
        let attempt = attempt(replies, "30000").await;
        let failure = attempt.end.expect_err("the answer settles nothing");
        assert_eq!(*failure.current_context(), RequestError::NoOutcome);
        assert_eq!(attempt.known, handle());
    }
    let nameless = ScriptedReply::raw_json(StatusCode::OK, "{}");
    let attempt = attempt(vec![nameless], "30000").await;
    let failure = attempt.end.expect_err("the answer settles nothing");
    assert_eq!(*failure.current_context(), RequestError::NoOutcome);
    assert_eq!(attempt.known, None);
}

#[nervix_primitives::test]
async fn a_statement_that_outlasts_its_attempt_is_ended_and_its_end_confirmed() {
    let replies = vec![
        running(),
        ScriptedReply::Silence,
        cancelling(),
        running(),
        failed("000604", "57014"),
    ];
    let attempt = attempt(replies, "200").await;
    let Ok(StatementEnd::Cancelled(late)) = attempt.end else {
        panic!("the statement was cancelled: {:?}", attempt.end);
    };
    assert_eq!(*late.current_context(), RequestError::OutOfTime);
    let elapsed = late
        .downcast_ref::<DeadlineElapsed>()
        .expect("the deadline that passed is beneath");
    assert_eq!(
        elapsed.to_string(),
        "reading the status of the statement did not finish within timeout_ms 200ms"
    );
    let status = format!("GET /{HANDLE}");
    let cancel = format!("POST /{HANDLE}/cancel");
    assert_eq!(
        attempt.requests,
        [
            "POST ",
            status.as_str(),
            cancel.as_str(),
            status.as_str(),
            status.as_str()
        ]
    );
}

/// The statement may be done before the request to end it arrives, and then it counts.
#[nervix_primitives::test]
async fn a_statement_that_finished_before_it_was_ended_has_finished() {
    let replies = vec![running(), ScriptedReply::Silence, cancelling(), inserted(3)];
    let attempt = attempt(replies, "200").await;
    assert!(
        matches!(attempt.end, Ok(StatementEnd::Finished(Count(3)))),
        "{:?}",
        attempt.end
    );
}

/// The statement failed for a reason of its own before it could be ended.
#[nervix_primitives::test]
async fn a_statement_that_failed_before_it_was_ended_says_why() {
    let replies = vec![
        running(),
        ScriptedReply::Silence,
        cancelling(),
        failed("100072", "22000"),
    ];
    let attempt = attempt(replies, "200").await;
    let Ok(StatementEnd::Failed(codes)) = attempt.end else {
        panic!("the statement failed: {:?}", attempt.end);
    };
    assert_eq!(codes.to_string(), "100072 (22000)");
}

#[nervix_primitives::test]
async fn a_request_to_end_a_statement_proves_nothing_by_itself() {
    // Neither the request to end it nor the question after that is answered.
    for replies in [
        vec![running(), ScriptedReply::Silence, ScriptedReply::Disconnect],
        vec![
            running(),
            ScriptedReply::Silence,
            cancelling(),
            ScriptedReply::Disconnect,
        ],
    ] {
        let attempt = attempt(replies, "200").await;
        let late = attempt
            .end
            .expect_err("nothing shows how the statement ended");
        assert_eq!(*late.current_context(), RequestError::OutOfTime);
        assert_eq!(attempt.known, handle());
    }
}

#[nervix_primitives::test]
async fn a_statement_without_a_name_cannot_be_ended() {
    let attempt = attempt(vec![ScriptedReply::Silence], "200").await;
    let late = attempt.end.expect_err("no answer arrived");
    assert_eq!(*late.current_context(), RequestError::OutOfTime);
    assert_eq!(attempt.known, None);
    assert_eq!(attempt.requests, ["POST "]);
}

/// The host drops an attempt when its stop deadline passes. What was learned until then stays.
#[nervix_primitives::test]
async fn a_dropped_attempt_leaves_the_handle_it_learned() {
    let account = TestAccount::answering(vec![running(), ScriptedReply::Silence]).await;
    let settings: Settings = account.settings();
    let executor = Executor::default();
    let client = account.open(&settings, &executor);
    let charge = executor
        .reserve(DataKind::Emitting, INLINE_JOB_BYTES)
        .await
        .expect("the node has the room");
    let mut room = AnswerRoom::new(charge);
    let mut known = None;
    {
        let run = client
            .statements
            .run::<Count>(submission(), &mut known, &mut room);
        let asked_for_the_status = async {
            while account.requests().len() < 2 {
                nervix_primitives::time::sleep(Duration::from_millis(1)).await;
            }
        };
        nervix_primitives::select! {
            end = run => panic!("the second request is never answered: {end:?}"),
            () = asked_for_the_status => {}
        }
    }
    assert_eq!(known, handle());
}
