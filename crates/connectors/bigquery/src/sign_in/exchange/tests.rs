//! Outside the layer order: what each request of a sign-in carries, how every kind of answer
//! ends, and the time both requests have together.

use std::time::Duration;

use nervix_connector_fake::FakeEmitterHost;
use nervix_execution::Executor;
#[cfg(not(feature = "shuttle"))]
use nervix_primitives::time::sleep;
use serde_json::{Value, json};

use super::*;
use crate::sign_in::scripted::{Expected, ScriptedServices, account, from_now, timeout_of};

const MACHINE: SignInStep = SignInStep::MachineIdentity;
const ACCOUNT: SignInStep = SignInStep::ServiceAccount;
const TIMEOUT: Duration = Duration::from_secs(30);

fn exchange_with(services: &StdArc<ScriptedServices>) -> SignInExchange {
    let services: StdArc<ScriptedServices> = StdArc::clone(services);
    SignInExchange::new(&account(), services, timeout_of(30_000))
}

fn deadline() -> Instant {
    Instant::now()
        .checked_add(TIMEOUT)
        .expect("half a minute from now fits the monotonic clock")
}

fn in_an_hour() -> Timestamp {
    from_now(Duration::from_secs(3600))
}

/// What one exchange over the replies `expected` ended with, and how each request was recorded.
struct Ended {
    outcome: Result<GrantedToken, SignInFailure>,
    recorded: Vec<(SignInStep, SignInOutcome)>,
}

async fn exchanged(expected: impl IntoIterator<Item = Expected>) -> Ended {
    let services = ScriptedServices::expecting(expected);
    let host = FakeEmitterHost::on(Executor::default());
    let outcome = exchange_with(&services).run(&host.host(), deadline()).await;
    assert_eq!(services.outstanding(), 0, "the exchange made every request");
    Ended {
        outcome,
        recorded: host.observations().sign_ins,
    }
}

#[nervix_primitives::test]
async fn the_machine_signs_in_for_the_account_and_each_service_gets_its_own_token_alone() {
    let expires = in_an_hour();
    let services = ScriptedServices::expecting([
        Expected::machine_token("machine-token", 3599),
        Expected::account_token("account-token", expires),
    ]);
    let host = FakeEmitterHost::on(Executor::default());
    let granted = exchange_with(&services)
        .run(&host.host(), deadline())
        .await
        .expect("both services grant their token");
    assert_eq!(granted.value.expose(), "account-token");
    assert_eq!(granted.expires, expires);
    assert_eq!(
        host.observations().sign_ins,
        [
            (MACHINE, SignInOutcome::Succeeded),
            (ACCOUNT, SignInOutcome::Succeeded)
        ]
    );

    let received = services.received();
    let [machine, account] = received.as_slice() else {
        panic!("a sign-in makes two requests, found {}", received.len());
    };
    assert_eq!((machine.step, account.step), (MACHINE, ACCOUNT));
    assert_eq!(machine.request.method(), http::Method::GET);
    assert_eq!(
        machine.request.uri(),
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/\
         token?scopes=https://www.googleapis.com/auth/cloud-platform"
    );
    assert_eq!(machine.request.headers()["metadata-flavor"], "Google");
    assert!(machine.request.headers().get("authorization").is_none());
    assert!(machine.request.headers().get("x-forwarded-for").is_none());
    assert!(machine.request.body().is_empty());

    assert_eq!(account.request.method(), http::Method::POST);
    assert_eq!(
        account.request.uri(),
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/\
         writer%40nervix-test.iam.gserviceaccount.com:generateAccessToken"
    );
    let authorization = &account.request.headers()["authorization"];
    assert_eq!(authorization, "Bearer machine-token");
    assert!(authorization.is_sensitive());
    let asked: Value =
        serde_json::from_slice(account.request.body()).expect("the request holds JSON");
    assert_eq!(
        asked,
        json!({
            "scope": [
                "https://www.googleapis.com/auth/bigquery.insertdata",
                "https://www.googleapis.com/auth/bigquery.readonly",
            ],
            "delegates": [],
        })
    );
}

/// Stands in every broken answer, which can repeat a token. No failure may show it.
const SECRET: &str = "secret-of-an-answer";

#[nervix_primitives::test]
async fn an_answer_that_is_no_usable_machine_token_ends_the_sign_in_before_the_second_request() {
    let unmarked = |mark: Option<&'static str>| {
        let mut expected = Expected::machine_token(SECRET, 3599);
        if let crate::sign_in::scripted::Reply::Answers { headers, .. } = &mut expected.reply {
            headers.clear();
            if let Some(mark) = mark {
                headers.insert(METADATA_FLAVOR, HeaderValue::from_static(mark));
            }
        }
        expected
    };
    let answered = |body: String| Expected::answer(MACHINE, StatusCode::OK, body);
    let transient = SignInOutcome::Transient;
    let misconfigured = SignInOutcome::Misconfigured;
    for (expected, error, outcome) in [
        (
            unmarked(None),
            SignInError::AnotherService { step: MACHINE },
            misconfigured,
        ),
        (
            unmarked(Some("google")),
            SignInError::AnotherService { step: MACHINE },
            misconfigured,
        ),
        (
            answered(SECRET.to_owned()),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            answered(json!({"access_token": SECRET}).to_string()),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            answered(json!({"expires_in": 3599, "error": SECRET}).to_string()),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            Expected::machine_token("", 3599),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            Expected::machine_token(&format!("{SECRET}\nsecond-line"), 3599),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        // The library would panic over a lifetime that ends after its calendar does.
        (
            Expected::machine_token(SECRET, u64::MAX),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            Expected::machine_token(SECRET, u64::from(u32::MAX) + 1),
            SignInError::Malformed { step: MACHINE },
            transient,
        ),
        (
            Expected::machine_token(SECRET, 0),
            SignInError::Expired { step: MACHINE },
            transient,
        ),
        // Too short to last through the second request.
        (
            Expected::machine_token(SECRET, 9),
            SignInError::Expired { step: MACHINE },
            transient,
        ),
        (
            Expected::failure(MACHINE, SignInError::Unreachable { step: MACHINE }),
            SignInError::Unreachable { step: MACHINE },
            transient,
        ),
    ] {
        let Ended {
            outcome: ended,
            recorded,
        } = exchanged([expected]).await;
        let failure = ended.expect_err("the answer holds no usable token");
        assert_eq!(failure.error(), error);
        assert_eq!(recorded, [(MACHINE, outcome)], "{error}");
        assert!(!format!("{failure:?}").contains(SECRET), "{failure:?}");
    }
}

#[nervix_primitives::test]
async fn a_machine_token_with_the_longest_lifetime_an_answer_can_state_serves() {
    let expires = in_an_hour();
    let Ended { outcome, .. } = exchanged([
        Expected::machine_token("machine-token", u64::from(u32::MAX)),
        Expected::account_token("account-token", expires),
    ])
    .await;
    let granted = outcome.expect("both services grant their token");
    assert_eq!(granted.expires, expires);
}

#[nervix_primitives::test]
async fn an_answer_that_is_no_usable_account_token_ends_the_sign_in() {
    let answered = |body: Value| Expected::answer(ACCOUNT, StatusCode::OK, body.to_string());
    let malformed = SignInError::Malformed { step: ACCOUNT };
    let expired = SignInError::Expired { step: ACCOUNT };
    let already_over = from_now(Duration::ZERO);
    for (expected, error) in [
        (Expected::answer(ACCOUNT, StatusCode::OK, SECRET), malformed),
        (answered(json!({"accessToken": SECRET})), malformed),
        (
            answered(json!({"accessToken": SECRET, "expireTime": SECRET})),
            malformed,
        ),
        // An instant past every timestamp Nervix can name.
        (
            answered(json!({"accessToken": SECRET, "expireTime": "9999-12-31T23:59:59Z"})),
            malformed,
        ),
        (
            Expected::account_token(&format!("{SECRET} second-word"), in_an_hour()),
            malformed,
        ),
        (Expected::account_token("", in_an_hour()), malformed),
        (Expected::account_token(SECRET, already_over), expired),
        (
            Expected::failure(ACCOUNT, SignInError::Unreachable { step: ACCOUNT }),
            SignInError::Unreachable { step: ACCOUNT },
        ),
    ] {
        let Ended { outcome, recorded } =
            exchanged([Expected::machine_token("machine-token", 3599), expected]).await;
        let failure = outcome.expect_err("the answer holds no usable token");
        assert_eq!(failure.error(), error);
        assert_eq!(
            recorded,
            [
                (MACHINE, SignInOutcome::Succeeded),
                (ACCOUNT, SignInOutcome::Transient)
            ],
            "{error}"
        );
        assert!(!format!("{failure:?}").contains(SECRET), "{failure:?}");
    }
}

#[nervix_primitives::test]
async fn a_refusal_of_either_request_is_what_google_says_and_not_a_broken_answer() {
    let denied = json!({
        "error": {"code": 403, "message": SECRET, "status": "PERMISSION_DENIED"}
    });
    let Ended { outcome, recorded } = exchanged([
        Expected::machine_token("machine-token", 3599),
        Expected::answer(ACCOUNT, StatusCode::FORBIDDEN, denied.to_string()),
    ])
    .await;
    let failure = outcome.expect_err("the machine may not act as the account");
    assert!(matches!(failure.error(), SignInError::NotAuthorized(_)));
    assert!(!format!("{failure:?}").contains(SECRET), "{failure:?}");
    assert_eq!(
        recorded,
        [
            (MACHINE, SignInOutcome::Succeeded),
            (ACCOUNT, SignInOutcome::Misconfigured)
        ]
    );

    let Ended { outcome, recorded } =
        exchanged([Expected::answer(MACHINE, StatusCode::NOT_FOUND, SECRET)]).await;
    let failure = outcome.expect_err("the machine has no account of its own");
    assert!(matches!(failure.error(), SignInError::NoMachineAccount(_)));
    assert_eq!(recorded, [(MACHINE, SignInOutcome::Misconfigured)]);
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test(start_paused = true)]
async fn both_requests_end_within_the_clients_one_timeout() {
    for (expected, text) in [
        (
            vec![Expected::stall(MACHINE)],
            "the request to Google's metadata server did not finish within timeout_ms 30s",
        ),
        (
            vec![
                Expected::machine_token("machine-token", 3599),
                Expected::stall(ACCOUNT),
            ],
            "the request to Google's IAM service did not finish within timeout_ms 30s",
        ),
    ] {
        let requests = expected.len();
        let services = ScriptedServices::expecting(expected);
        let host = FakeEmitterHost::on(Executor::default());
        let began = Instant::now();
        let until = deadline();
        // The emitter already waited for a while before its turn came, which counts too.
        sleep(Duration::from_secs(12)).await;
        let failure = exchange_with(&services)
            .run(&host.host(), until)
            .await
            .expect_err("one of the services never answers");
        assert_eq!(began.elapsed(), TIMEOUT);
        assert_eq!(failure.error().to_string(), text);
        let recorded = host.observations().sign_ins;
        assert_eq!(recorded.len(), requests);
        assert_eq!(
            recorded.last().map(|(_, outcome)| *outcome),
            Some(SignInOutcome::Transient)
        );
    }
}

/// Google's services as a client reaches them, over an HTTP client that is never used.
fn unused_google_services() -> GoogleServices {
    let client = HttpClient::builder()
        .no_proxy()
        .build()
        .expect("a client without settings builds");
    GoogleServices::new(client, timeout_of(5_000), timeout_of(30_000))
}

#[nervix_primitives::test]
async fn a_request_that_names_another_address_is_never_sent() {
    let services = unused_google_services();
    for (step, uri) in [
        (MACHINE, "http://metadata.google.internal.example.com/token"),
        (MACHINE, "http://metadata.google.internal:8080/token"),
        (MACHINE, "https://metadata.google.internal/token"),
        (MACHINE, "http://someone@metadata.google.internal/token"),
        (MACHINE, "http://127.0.0.1/token"),
        (MACHINE, "/token"),
        (ACCOUNT, "https://metadata.google.internal/token"),
        (ACCOUNT, "http://iamcredentials.googleapis.com/v1"),
        (ACCOUNT, "https://iamcredentials.googleapis.com:8443/v1"),
        (
            ACCOUNT,
            "https://iamcredentials.googleapis.com.example.com/v1",
        ),
        (ACCOUNT, "https://iam.googleapis.com/v1"),
    ] {
        let request = http::Request::builder()
            .uri(uri)
            .body(Bytes::new())
            .expect("the request is well formed");
        let failure = match services.send(step, request).await {
            Ok(_) => panic!("{uri} must not be asked"),
            Err(failure) => failure,
        };
        assert_eq!(failure.error(), SignInError::Misdirected { step }, "{uri}");
    }
}

#[nervix_primitives::test]
async fn an_answer_is_read_whole_up_to_its_bound_and_no_further() {
    let services = unused_google_services();
    let limit = usize::try_from(BIGQUERY_SIGN_IN_REPLY_BYTES).expect("the bound fits memory");
    for (length, fits) in [(0, true), (limit, true), (limit + 1, false)] {
        let sent = vec![b'a'; length];
        let mut response = reqwest::Response::from(http::Response::new(sent.clone()));
        let mut body = BoundedBody::empty(BIGQUERY_SIGN_IN_REPLY_BYTES, None);
        let read = services.read(ACCOUNT, &mut response, &mut body).await;
        if fits {
            read.expect("the answer fits its bound");
            assert_eq!(body.bytes(), sent);
        } else {
            let failure = read.expect_err("the answer is longer than its bound");
            assert_eq!(
                failure.error(),
                SignInError::TooLarge {
                    step: ACCOUNT,
                    limit: BIGQUERY_SIGN_IN_REPLY_BYTES
                }
            );
        }
    }
}
