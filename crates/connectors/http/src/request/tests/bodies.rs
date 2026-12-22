//! How a polling ingestor judges an answer by its body, and how long it waits for one it reads
//! whole.
//!
//! Layer: test harness.
//!
//! - **Owns.** The poll each verdict on a body ends as, the errors a body its arms cannot read
//!   raises, and the bound of a silent body.
//! - **Depends on.** The polling ingestor, the loopback endpoints and plans of the enclosing tests.
//! - **Must not know.** What the host does with a poll, or how the arms read a body.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use nervix_models::{
    ConnectorOutcome, HttpBodyCondition, HttpJudgedBody, HttpResponseFormat, HttpResponseReader,
};

use super::*;

/// Arms for a service that answers 200 to every poll and reports a failure in the body, which they
/// read as JSON.
fn body_arms() -> HttpResponseRules {
    let testing = |matcher: &str, outcome| HttpResponseArm {
        statuses: vec![HttpStatusPattern::Status(200)],
        condition: Some(HttpBodyCondition {
            matcher: matcher.to_string(),
            code: Some(".error".to_string()),
        }),
        outcome,
    };
    let rules = HttpResponseRules {
        body: Some(HttpJudgedBody {
            format: HttpResponseFormat::Json,
            max_size: None,
        }),
        arms: vec![
            testing(".error == \"busy\"", HttpResponseOutcome::Retry),
            testing(".error == \"expired\"", HttpResponseOutcome::Misconfigured),
            testing(".error", HttpResponseOutcome::Refused),
            HttpResponseArm {
                statuses: vec![HttpStatusPattern::Hundred(2)],
                condition: None,
                outcome: HttpResponseOutcome::Ok,
            },
        ],
        any: HttpResponseOutcome::RefusedAsDestinationLimit,
    };
    rules
        .validate(HttpResponseReader::PollingIngestor)
        .expect("a statement can write these arms");
    rules
}

/// Polls an endpoint whose one answer is `answer`, through an ingestor whose [`body_arms`] judge it
/// and which reads at most 32 bytes of a body.
async fn judged(answer: &'static [u8]) -> IngestorResult<IngestorPoll> {
    let listener = nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback listener binds");
    let origin = listener.local_addr().expect("the listener has an address");
    let served = nervix_primitives::task::spawn(answer_requests(listener, vec![answer]));
    let mut plan = polling_plan(format!("http://{origin}/events"), "false");
    plan.response = HttpPollResponse::Whole {
        max_body_size: "32B".parse().expect("a byte size"),
    };
    plan.responses = body_arms();
    let mut ingestor = opened(plan).await;
    let host = nervix_connector_fake::FakeIngestorHost::default().host();
    let answered = ingestor.poll(&host, beat()).await;
    served.await.expect("the endpoint answered its request");
    answered
}

/// The refusal `answer` ends its poll as.
async fn refusal(answer: &'static [u8]) -> RefusedPollAnswer {
    let poll = judged(answer)
        .await
        .expect("a refused answer is for the ingestor's own arms");
    let IngestorPollAnswer::Refused(refused) = poll.answer else {
        panic!("the answer must be refused");
    };
    refused
}

/// The payloads of the messages `answer` delivers.
async fn payloads(answer: &'static [u8]) -> Vec<Vec<u8>> {
    let poll = judged(answer).await.expect("the arms call the answer OK");
    let IngestorPollAnswer::Messages(messages) = poll.answer else {
        panic!("a body read whole arrives as a message");
    };
    messages
        .into_iter()
        .map(|message| message.payload)
        .collect()
}

/// An answer the arms call `OK` is the data it was read as, byte for byte, whether a condition or
/// its status decided it.
#[nervix_primitives::test]
async fn a_body_the_arms_accept_is_the_polls_data() {
    assert_eq!(
        payloads(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"id\" : 1}")
            .await,
        [b"{\"id\" : 1}"]
    );
    assert_eq!(
        payloads(b"HTTP/1.1 201 Created\r\nContent-Length: 3\r\nConnection: close\r\n\r\n<a>")
            .await,
        [b"<a>"],
        "an arm that tests no body decides before the format matters"
    );
    assert_eq!(
        payloads(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await,
        [b""],
        "the arms test no body at all as null"
    );
    assert!(
        payloads(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .is_empty()
    );
}

/// An answer whose body the arms refuse keeps the service's own code and the body; one they call
/// another outcome names the code beside the status.
#[nervix_primitives::test]
async fn a_body_that_reports_a_failure_is_the_failure_its_arm_names() {
    let refused = refusal(
        b"HTTP/1.1 200 OK\r\nX-Trace: a\r\nContent-Length: 16\r\nConnection: close\r\n\r\n\
          {\"error\":\"gone\"}",
    )
    .await;
    assert_eq!(refused.class, RejectedErrorClass::Refused);
    assert_eq!(refused.external_code, ExternalErrorCode::new("gone"));
    assert_eq!(
        refused.payload.as_deref(),
        Some(&b"{\"error\":\"gone\"}"[..])
    );
    assert_eq!(values_of(&refused.headers, "x-trace"), ["a"]);
    assert_eq!(
        refused.metadata.values(),
        [
            RetainedIngestMetadataValue::U16(200),
            RetainedIngestMetadataValue::Datetime(beat()),
        ]
    );
    assert_eq!(
        format!("{:#}", refused.cause),
        "the source of the HTTP ingestor refused its poll: HTTP ingestor returned status 200 OK"
    );

    let connector = ConnectorKind::Http.keyword();
    for (answer, context, wait, rendered) in [
        (
            b"HTTP/1.1 200 OK\r\nRetry-After: 30\r\nContent-Length: 16\r\n\
              Connection: close\r\n\r\n{\"error\":\"busy\"}"
                .as_slice(),
            IngestorError::Read { connector },
            Some(Duration::from_secs(30)),
            "failed to read from HTTP ingestor: HTTP ingestor returned status 200 OK and code \
             'busy'",
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\n\
              {\"error\":\"busy\"}",
            IngestorError::Read { connector },
            None,
            "failed to read from HTTP ingestor: HTTP ingestor returned status 200 OK and code \
             'busy'",
        ),
        (
            b"HTTP/1.1 200 OK\r\nRetry-After: 30\r\nContent-Length: 19\r\n\
              Connection: close\r\n\r\n{\"error\":\"expired\"}",
            IngestorError::Misconfigured { connector },
            None,
            "the external setup for the HTTP ingestor prevents this operation: HTTP ingestor \
             returned status 200 OK and code 'expired'",
        ),
    ] {
        let Err(failure) = judged(answer).await else {
            panic!("the poll must fail: {rendered}");
        };
        assert_eq!(*failure.current_context(), context);
        assert_eq!(
            failure
                .downcast_ref::<BackoffHint>()
                .map(|hint| hint.delay()),
            wait
        );
        assert_eq!(format!("{failure:#}"), rendered);
    }
}

/// A body the arms cannot read is an error on the ingestor's own arms with the status as its code:
/// `codec` with the body, where it is not in their format, and `limit` without one, where it is
/// larger than the ingestor reads, whichever arm would have accepted the answer.
#[nervix_primitives::test]
async fn a_body_the_arms_cannot_read_is_the_ingestors_own_error() {
    let connector = ConnectorKind::Http.keyword();
    let unreadable =
        refusal(b"HTTP/1.1 200 OK\r\nContent-Length: 13\r\nConnection: close\r\n\r\n<html></html>")
            .await;
    assert_eq!(unreadable.class, RejectedErrorClass::Codec);
    assert_eq!(unreadable.payload.as_deref(), Some(&b"<html></html>"[..]));
    assert_eq!(unreadable.external_code, ExternalErrorCode::new("200"));
    assert_eq!(
        *unreadable.cause.current_context(),
        IngestorError::Unjudged { connector }
    );
    assert_eq!(
        unreadable.cause.current_context().outcome(),
        ConnectorOutcome::RecordRejection
    );
    assert!(
        format!("{:#}", unreadable.cause).starts_with(
            "the HTTP ingestor cannot read the answer its arms judge: failed to decode JSON \
             payload"
        ),
        "{:#}",
        unreadable.cause
    );

    for (answer, status) in [
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 33\r\nConnection: close\r\n\r\n".as_slice(),
            "200",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n\
              22\r\n{\"id\":111111111111111111111111111}\r\n0\r\n\r\n",
            "200",
        ),
        (
            b"HTTP/1.1 201 Created\r\nContent-Length: 33\r\nConnection: close\r\n\r\n",
            "201",
        ),
    ] {
        let oversized = refusal(answer).await;
        assert_eq!(oversized.class, RejectedErrorClass::Limit, "{status}");
        assert_eq!(oversized.payload, None, "{status}");
        assert_eq!(oversized.external_code, ExternalErrorCode::new(status));
        assert_eq!(
            format!("{:#}", oversized.cause),
            "the HTTP ingestor cannot read the answer its arms judge: HTTP ingestor response \
             exceeds MAX BODY SIZE 32B"
        );
    }

    let refused_by_status =
        refusal(b"HTTP/1.1 404 Not Found\r\nContent-Length: 33\r\nConnection: close\r\n\r\n").await;
    assert_eq!(
        refused_by_status.class,
        RejectedErrorClass::DestinationLimit,
        "the arm refused the answer before the size of its body mattered"
    );
    assert_eq!(refused_by_status.payload, None);
}

/// A body the arms test that breaks off is a read the next poll tries again: nothing says what the
/// service answered.
#[nervix_primitives::test]
async fn a_body_that_breaks_off_fails_its_poll() {
    let Err(failure) =
        judged(b"HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"error\"")
            .await
    else {
        panic!("half a body judges nothing");
    };
    assert_eq!(
        *failure.current_context(),
        IngestorError::Read {
            connector: ConnectorKind::Http.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<HttpRequestIngestorError>(),
        Some(&HttpRequestIngestorError::ResponseBody)
    );
}

/// Polls an endpoint that sends the first part of a body and no more, through `plan`'s ingestor.
async fn poll_a_silent_body(
    plan: impl FnOnce(String) -> HttpRequestIngestorPlan,
) -> IngestorResult<IngestorPoll> {
    let listener = nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("a loopback listener binds");
    let origin = listener.local_addr().expect("the listener has an address");
    let (_held, released) = nervix_primitives::sync::oneshot::channel::<()>();
    let served =
        nervix_primitives::task::spawn(answer_in_parts(listener, b"{\"id\":", released, b""));
    let mut ingestor = opened(plan(format!("http://{origin}/events"))).await;
    let host = nervix_connector_fake::FakeIngestorHost::default().host();
    let answered =
        nervix_primitives::time::timeout(Duration::from_secs(30), ingestor.poll(&host, beat()))
            .await
            .expect("a silent body ends within its client's deadlines");
    served.abort();
    answered
}

/// `idle_timeout_ms` bounds the silence of every body a poll reads whole. For an ingestor whose
/// codec reads value by value it is the only bound of one: the body of an answer its arms refuse,
/// whose error then reaches the arms without it.
#[nervix_primitives::test]
async fn a_silent_body_read_whole_ends_at_idle_timeout_ms() {
    let polled = poll_a_silent_body(|endpoint| {
        let mut plan = polling_plan(endpoint, "false");
        plan.config.push(ClientConfigEntry {
            key: "idle_timeout_ms".to_string(),
            value: "100".to_string(),
        });
        plan
    })
    .await;
    let Err(failure) = polled else {
        panic!("half a body is no payload");
    };
    assert_eq!(
        format!("{failure:#}"),
        "failed to read from HTTP ingestor: failed to read HTTP ingestor response body: waiting \
         for the next bytes of the response body did not finish within idle_timeout_ms 100ms"
    );

    let refused = poll_a_silent_body(|endpoint| {
        let mut plan = arriving_plan(endpoint, "100");
        plan.responses = HttpResponseRules::every_status(HttpResponseOutcome::Refused);
        plan
    })
    .await
    .expect("the refusal itself still reaches the ingestor's arms");
    let IngestorPollAnswer::Refused(refused) = refused.answer else {
        panic!("the arms refuse every answer");
    };
    assert_eq!(refused.class, RejectedErrorClass::Refused);
    assert_eq!(refused.payload, None);
}
