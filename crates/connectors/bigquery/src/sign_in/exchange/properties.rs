//! Outside the layer order: a sign-in brings exactly the token Google grants, and no other answer
//! is read as one.

use std::time::Duration;

use nervix_connector_fake::FakeEmitterHost;
use nervix_execution::Executor;
use nervix_primitives::runtime::Builder;
use serde_json::{Map, Value, json};

use super::*;
use crate::sign_in::scripted::{Expected, ScriptedServices, account, from_now, timeout_of};

/// Every character an `Authorization` header can carry in a token, the ones JSON escapes included.
fn token_text(bytes: &[u8]) -> String {
    let mut text = String::from("t");
    for byte in bytes {
        let visible = byte % 94;
        text.push(char::from(b'!' + visible));
    }
    text
}

/// What one exchange over the replies `expected` ended with, the requests it made, and how many
/// of them the host recorded.
struct Ended {
    outcome: Result<GrantedToken, SignInFailure>,
    received: Vec<crate::sign_in::scripted::Received>,
    recorded: usize,
}

fn exchanged(expected: Vec<Expected>) -> Ended {
    Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("a runtime without drivers but the timer builds")
        .block_on(async {
            let services = ScriptedServices::expecting(expected);
            let asked: StdArc<ScriptedServices> = StdArc::clone(&services);
            let exchange = SignInExchange::new(&account(), asked, timeout_of(30_000));
            let host = FakeEmitterHost::on(Executor::default());
            let deadline = Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("half a minute from now fits the monotonic clock");
            let outcome = exchange.run(&host.host(), deadline).await;
            Ended {
                outcome,
                received: services.received(),
                recorded: host.observations().sign_ins.len(),
            }
        })
}

/// The tokens both services grant, and how long each lasts beyond a minute.
#[derive(Debug, bolero::TypeGenerator)]
struct Granted {
    machine: Vec<u8>,
    machine_seconds: u32,
    account: Vec<u8>,
    account_seconds: u32,
    /// Fields a later version of either answer can add.
    added: Option<u8>,
}

fn with_added(mut body: Value, added: Option<u8>) -> String {
    if let (Some(added), Value::Object(fields)) = (added, &mut body) {
        fields.insert("added".to_owned(), json!({ "value": added }));
    }
    body.to_string()
}

#[test]
fn bolero_a_sign_in_brings_exactly_the_token_google_grants() {
    bolero::check!()
        .with_type::<Granted>()
        .with_max_len(512)
        .with_iterations(256)
        .for_each(|granted: &Granted| {
            let machine = token_text(&granted.machine);
            let account = token_text(&granted.account);
            let lasts = Duration::from_secs(60)
                .checked_add(Duration::from_secs(u64::from(granted.account_seconds)))
                .expect("a minute and a u32 of seconds fit a duration");
            let expires = from_now(lasts);
            let ended = exchanged(vec![
                Expected::answer(
                    SignInStep::MachineIdentity,
                    StatusCode::OK,
                    with_added(
                        json!({
                            "access_token": machine,
                            "expires_in": granted.machine_seconds.saturating_add(60),
                        }),
                        granted.added,
                    ),
                ),
                Expected::answer(
                    SignInStep::ServiceAccount,
                    StatusCode::OK,
                    with_added(
                        json!({"accessToken": account, "expireTime": expires.to_rfc3339()}),
                        granted.added,
                    ),
                ),
            ]);
            let token = ended.outcome.expect("both services granted a usable token");
            assert_eq!(token.value.expose(), account);
            assert_eq!(token.expires, expires);
            let [first, second] = ended.received.as_slice() else {
                panic!("a sign-in makes two requests");
            };
            assert!(first.request.headers().get("authorization").is_none());
            assert_eq!(
                second.request.headers()["authorization"].as_bytes(),
                format!("Bearer {machine}").as_bytes()
            );
            assert_eq!(ended.recorded, 2);
        });
}

/// The fields of a token's answer, each missing, of another kind or with any value.
#[derive(Debug, bolero::TypeGenerator)]
enum AnyField {
    Missing,
    Null,
    Number(u64),
    Negative(i64),
    Text(String),
    Token(Vec<u8>),
    /// A date in the form Google writes, with any numbers in it.
    Instant {
        year: u16,
        month: u8,
        day: u8,
        second: u8,
    },
}

impl AnyField {
    fn insert_into(&self, fields: &mut Map<String, Value>, name: &str) {
        let value = match self {
            Self::Missing => return,
            Self::Null => Value::Null,
            Self::Number(number) => json!(number),
            Self::Negative(number) => json!(number),
            Self::Text(text) => json!(text),
            Self::Token(bytes) => json!(token_text(bytes)),
            Self::Instant {
                year,
                month,
                day,
                second,
            } => json!(format!("{year:04}-{month:02}-{day:02}T00:00:{second:02}Z")),
        };
        fields.insert(name.to_owned(), value);
    }
}

#[derive(Debug, bolero::TypeGenerator)]
enum AnyBody {
    Bytes(Vec<u8>),
    Fields {
        token: AnyField,
        expiry: AnyField,
        error: Option<String>,
    },
}

/// Any answer at all to one of the two requests.
#[derive(Debug, bolero::TypeGenerator)]
struct AnyAnswer {
    to_account: bool,
    /// Mostly HTTP 200, which is the one status whose body can hold a token.
    status: Option<u16>,
    body: AnyBody,
}

#[test]
fn bolero_no_other_answer_is_read_as_a_token() {
    bolero::check!()
        .with_type::<AnyAnswer>()
        .with_max_len(512)
        .with_iterations(256)
        .for_each(|answer: &AnyAnswer| {
            let (step, token_name, expiry_name) = if answer.to_account {
                (SignInStep::ServiceAccount, "accessToken", "expireTime")
            } else {
                (SignInStep::MachineIdentity, "access_token", "expires_in")
            };
            let status = match answer.status {
                None => StatusCode::OK,
                Some(number) => StatusCode::from_u16(100 + number % 900)
                    .expect("every number from 100 to 999 is a status"),
            };
            let body = match &answer.body {
                AnyBody::Bytes(bytes) => bytes.clone(),
                AnyBody::Fields {
                    token,
                    expiry,
                    error,
                } => {
                    let mut fields = Map::new();
                    token.insert_into(&mut fields, token_name);
                    expiry.insert_into(&mut fields, expiry_name);
                    if let Some(error) = error {
                        fields.insert("error".to_owned(), json!({ "status": error }));
                    }
                    Value::Object(fields).to_string().into_bytes()
                }
            };
            let granted_after = "token-of-the-other-step";
            let mut expected = Vec::new();
            if answer.to_account {
                expected.push(Expected::machine_token(granted_after, 3599));
            }
            expected.push(Expected::answer(step, status, body.clone()));
            if !answer.to_account {
                let expires = from_now(Duration::from_secs(3600));
                expected.push(Expected::account_token(granted_after, expires));
            }

            let ended = exchanged(expected);
            assert_eq!(ended.recorded, ended.received.len());
            let answered: Option<Value> = serde_json::from_slice(&body).ok();
            let stated = answered
                .as_ref()
                .and_then(|answer| answer[token_name].as_str());
            match ended.outcome {
                Ok(token) => {
                    assert_eq!(status, StatusCode::OK);
                    let used = if answer.to_account {
                        token.value.expose().to_owned()
                    } else {
                        let sent = &ended.received[1].request.headers()["authorization"];
                        let sent = sent.to_str().expect("a token is visible text");
                        sent["Bearer ".len()..].to_owned()
                    };
                    assert_eq!(stated, Some(used.as_str()), "the token is the answer's own");
                }
                Err(failure) => {
                    let shown = format!("{failure:?} {}", failure.error());
                    if let Some(stated) = stated
                        && stated.len() > "token".len()
                    {
                        assert!(!shown.contains(stated), "{shown}");
                    }
                }
            }
        });
}
