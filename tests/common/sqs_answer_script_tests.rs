//! Regressions for the answer script a scenario stands in front of the SQS service.
//!
//! Layer: test harness.
//! - **Owns.** A stand-in service behind the script, the requests a client sends through the
//!   script, and what the stand-in received of them.
//! - **Depends on.** The SQS answer script, the HTTP receiver as the stand-in service, Reqwest,
//!   `serde_json` and the primitives boundary's time limits.
//! - **Must not know.** Scenario state, Nervix, or the SQS JSON protocol beyond the requests and
//!   answers the script reads.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use serde_json::{Value, json};

use crate::{
    http_receiver::{HttpReceiver, LengthPolicy, ReceiverResponse, ReceiverTransport},
    sqs_answer_script::{SqsAnswerScript, SqsRefusal, SqsRequestRefusal},
};

/// How long a regression waits for a request the stand-in must receive. Generous, because each wait
/// ends as soon as the request arrives.
const REQUEST_BOUND: Duration = Duration::from_secs(30);

/// The text the refused message carries, and how the script refuses it.
const REFUSED_TEXT: &str = "refused-by-the-service";

fn refusal() -> SqsRefusal {
    SqsRefusal {
        code: "InvalidParameterValue".to_string(),
        message: "the message body holds a value the queue does not accept".to_string(),
    }
}

fn access_denied() -> SqsRequestRefusal {
    SqsRequestRefusal {
        status: http::StatusCode::BAD_REQUEST,
        error_type: "com.amazon.coral.service#AccessDeniedException".to_string(),
        query_code: Some("AccessDenied".to_string()),
    }
}

fn answer(line: &str) -> ReceiverResponse {
    line.parse()
        .assured("every regression's stand-in answer is a valid script line")
}

/// A stand-in service that answers every request `200` with `body`.
async fn service(body: &str) -> HttpReceiver {
    let service = HttpReceiver::start(
        SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        ReceiverTransport::Plain,
        LengthPolicy::Lenient,
    )
    .await
    .assured("a loopback receiver binds an ephemeral port");
    service.answer_unscripted_requests_with(answer(&format!(
        "respond 200; header content-type: application/x-amz-json-1.0; body {body}"
    )));
    service
}

async fn script(service: &HttpReceiver) -> SqsAnswerScript {
    let origin = url::Url::parse(&service.origin()).assured("a receiver's origin is a URL");
    SqsAnswerScript::start(origin)
        .await
        .assured("a loopback script binds an ephemeral port")
}

/// What the script answered one request with.
struct Answered {
    status: u16,
    query_error: Option<String>,
    body: Value,
}

/// Sends a request for `action` with `body` through `script`.
async fn send(script: &SqsAnswerScript, action: &str, body: &Value) -> Answered {
    let answer = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/", script.local_port()))
        .header("content-type", "application/x-amz-json-1.0")
        .header("x-amz-target", format!("AmazonSQS.{action}"))
        .body(body.to_string())
        .send()
        .await
        .assured("the script answers every request it serves");
    let status = answer.status().as_u16();
    let query_error = answer.headers().get("x-amzn-query-error").map(|value| {
        value
            .to_str()
            .assured("the script writes the query error as text")
            .to_string()
    });
    let bytes = answer
        .bytes()
        .await
        .assured("the script's answer has a complete body");
    let body = serde_json::from_slice(&bytes).assured("the script's answers are JSON");
    Answered {
        status,
        query_error,
        body,
    }
}

/// The JSON bodies of every request the stand-in received once it received `expected` of them.
async fn received(service: &HttpReceiver, expected: usize) -> Vec<Value> {
    let captured = service
        .wait_for_requests(expected, REQUEST_BOUND)
        .await
        .assured("the stand-in receives every request the script forwards");
    let mut bodies = Vec::with_capacity(captured.len());
    for request in captured {
        bodies.push(serde_json::from_slice(&request.body).assured("the script forwards JSON"));
    }
    bodies
}

fn message(body: &str) -> Value {
    json!({ "QueueUrl": "http://localhost/000000000000/orders", "MessageBody": body })
}

fn batch(bodies: &[&str]) -> Value {
    let mut entries = Vec::with_capacity(bodies.len());
    for (index, body) in bodies.iter().enumerate() {
        entries.push(json!({ "Id": format!("m{index}"), "MessageBody": body }));
    }
    json!({ "QueueUrl": "http://localhost/000000000000/orders", "Entries": entries })
}

#[nervix_primitives::test]
async fn a_request_the_script_was_not_armed_for_reaches_the_service_unchanged() {
    let service = service(r#"{"MessageId":"sent"}"#).await;
    let script = script(&service).await;
    script.refuse_messages_carrying(REFUSED_TEXT.to_string(), refusal());

    let answered = send(&script, "SendMessage", &message("an ordinary message")).await;

    assert_eq!(answered.status, 200);
    assert_eq!(answered.body, json!({ "MessageId": "sent" }));
    assert_eq!(answered.query_error, None);
    let captured = service
        .wait_for_requests(1, REQUEST_BOUND)
        .await
        .assured("the stand-in receives the forwarded request");
    assert_eq!(
        captured[0].header_values("x-amz-target"),
        vec![b"AmazonSQS.SendMessage".as_slice()]
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&captured[0].body).assured("the script forwards JSON"),
        message("an ordinary message")
    );
}

#[nervix_primitives::test]
async fn a_denied_action_is_answered_as_an_access_refusal_and_never_reaches_the_service() {
    let service = service(r#"{"MessageId":"sent"}"#).await;
    let script = script(&service).await;
    script.refuse_requests_for("ReceiveMessage".to_string(), access_denied());
    script.refuse_requests_for(
        "GetQueueUrl".to_string(),
        SqsRequestRefusal {
            status: http::StatusCode::FORBIDDEN,
            error_type: "InvalidClientTokenId".to_string(),
            query_code: None,
        },
    );

    let denied = send(
        &script,
        "ReceiveMessage",
        &json!({ "QueueUrl": "http://localhost/000000000000/orders" }),
    )
    .await;
    let bad_token = send(&script, "GetQueueUrl", &json!({ "QueueName": "orders" })).await;
    let passed = send(&script, "SendMessage", &message("an ordinary message")).await;

    assert_eq!(denied.status, 400);
    assert_eq!(denied.query_error.as_deref(), Some("AccessDenied;Sender"));
    assert_eq!(
        denied.body["__type"],
        json!("com.amazon.coral.service#AccessDeniedException")
    );
    assert_eq!(bad_token.status, 403);
    assert_eq!(bad_token.query_error, None);
    assert_eq!(bad_token.body["__type"], json!("InvalidClientTokenId"));
    assert_eq!(passed.status, 200);
    assert_eq!(
        received(&service, 1).await,
        vec![message("an ordinary message")],
        "only the request the script passed reaches the service"
    );
}

#[nervix_primitives::test]
async fn a_message_carrying_the_refused_text_is_refused_whole_and_never_reaches_the_service() {
    let service = service(r#"{"MessageId":"sent"}"#).await;
    let script = script(&service).await;
    script.refuse_messages_carrying(REFUSED_TEXT.to_string(), refusal());

    let refused = send(&script, "SendMessage", &message(REFUSED_TEXT)).await;
    let passed = send(&script, "SendMessage", &message("an ordinary message")).await;

    assert_eq!(refused.status, 400);
    assert_eq!(
        refused.query_error.as_deref(),
        Some("InvalidParameterValue;Sender")
    );
    assert_eq!(
        refused.body,
        json!({
            "__type": "com.amazonaws.sqs#InvalidParameterValue",
            "message": "the message body holds a value the queue does not accept",
        })
    );
    assert_eq!(passed.status, 200);
    assert_eq!(
        received(&service, 1).await,
        vec![message("an ordinary message")]
    );
}

#[nervix_primitives::test]
async fn a_batch_reaches_the_service_without_its_refused_entries_which_come_back_failed() {
    let service = service(
        r#"{"Successful":[{"Id":"m0","MessageId":"a"},{"Id":"m2","MessageId":"b"}],"Failed":[]}"#,
    )
    .await;
    let script = script(&service).await;
    script.refuse_messages_carrying(REFUSED_TEXT.to_string(), refusal());

    let answered = send(
        &script,
        "SendMessageBatch",
        &batch(&["first", REFUSED_TEXT, "third"]),
    )
    .await;

    assert_eq!(answered.status, 200);
    assert_eq!(
        answered.body,
        json!({
            "Successful": [{ "Id": "m0", "MessageId": "a" }, { "Id": "m2", "MessageId": "b" }],
            "Failed": [{
                "Id": "m1",
                "SenderFault": true,
                "Code": "InvalidParameterValue",
                "Message": "the message body holds a value the queue does not accept",
            }],
        })
    );
    let forwarded = received(&service, 1).await;
    assert_eq!(
        forwarded,
        vec![json!({
            "QueueUrl": "http://localhost/000000000000/orders",
            "Entries": [
                { "Id": "m0", "MessageBody": "first" },
                { "Id": "m2", "MessageBody": "third" },
            ],
        })]
    );
}

#[nervix_primitives::test]
async fn a_batch_every_entry_of_which_is_refused_never_reaches_the_service() {
    let service = service(r#"{"MessageId":"sent"}"#).await;
    let script = script(&service).await;
    script.refuse_messages_carrying(REFUSED_TEXT.to_string(), refusal());

    let answered = send(
        &script,
        "SendMessageBatch",
        &batch(&[REFUSED_TEXT, REFUSED_TEXT]),
    )
    .await;
    let passed = send(&script, "SendMessage", &message("an ordinary message")).await;

    assert_eq!(answered.status, 200);
    let failed = answered.body["Failed"]
        .as_array()
        .verified("the script answers a batch with a failed list");
    assert_eq!(answered.body["Successful"], json!([]));
    assert_eq!(failed.len(), 2);
    assert_eq!(failed[0]["Id"], json!("m0"));
    assert_eq!(failed[1]["Id"], json!("m1"));
    assert_eq!(passed.status, 200);
    assert_eq!(
        received(&service, 1).await,
        vec![message("an ordinary message")]
    );
}

#[nervix_primitives::test]
async fn passing_every_request_ends_every_refusal() {
    let service = service(r#"{"MessageId":"sent"}"#).await;
    let script = script(&service).await;
    script.refuse_requests_for("SendMessage".to_string(), access_denied());
    script.refuse_messages_carrying(REFUSED_TEXT.to_string(), refusal());

    script.pass_every_request();
    let passed = send(&script, "SendMessage", &message(REFUSED_TEXT)).await;

    assert_eq!(passed.status, 200);
    assert_eq!(received(&service, 1).await, vec![message(REFUSED_TEXT)]);
}
