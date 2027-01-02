//! Scripted answers of Google's two sign-in services, for this crate's tests.
//!
//! Layer: harness.
//!
//! - **Owns.** The answers a test gives to the sign-in requests it expects, in their order, and
//!   the requests that arrived.
//! - **Depends on.** The seam the exchange sends its requests through.
//! - **Must not know.** When an emitter signs in, or what it does with a token.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "answers the sign-in requests of this crate's tests")
)]

use std::{collections::VecDeque, future::pending, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use nervix_connector::{ClientConfigReader, ConfiguredDeadline, physical_time::actual_utc_now};
use nervix_connector_bigquery_declarations::{BigQueryDeclarations, ServiceAccountEmail};
use nervix_models::{ClientConfigEntry, SignInStep, Timestamp};
use nervix_primitives::sync::{StdArc, blocking::Mutex};
use reqwest::{
    StatusCode,
    header::{HeaderMap, HeaderValue},
};
use serde_json::json;
use zeroize::Zeroizing;

use super::{
    exchange::{Answer, SignInServices},
    failure::{SignInError, SignInFailure},
};

/// The account the tests sign in as.
pub(crate) const ACCOUNT: &str = "writer@nervix-test.iam.gserviceaccount.com";

pub(crate) fn account() -> ServiceAccountEmail {
    ServiceAccountEmail::parse(ACCOUNT).expect("the tests' account has a valid address")
}

/// The instant at which a token ends that lasts `lasts` from now.
pub(crate) fn from_now(lasts: Duration) -> Timestamp {
    actual_utc_now()
        .checked_add(lasts)
        .expect("a u32 of seconds from now is an instant")
}

/// A client's `timeout_ms` of `milliseconds`.
pub(crate) fn timeout_of(milliseconds: u64) -> ConfiguredDeadline {
    let config = [ClientConfigEntry {
        key: "timeout_ms".to_owned(),
        value: milliseconds.to_string(),
    }];
    let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(&config);
    ConfiguredDeadline::timeout(reader)
        .expect("a whole number of milliseconds is a valid deadline")
        .expect("the client sets timeout_ms")
}

/// What a scripted service does with one request.
pub(crate) enum Reply {
    Answers {
        status: StatusCode,
        headers: HeaderMap,
        body: Vec<u8>,
    },
    Fails(SignInError),
    /// It takes the request and never answers it.
    Stalls,
}

/// One request the test expects, by the step it belongs to, and its reply.
pub(crate) struct Expected {
    pub(crate) step: SignInStep,
    pub(crate) reply: Reply,
}

impl Expected {
    /// The answer with `status` and `body` to the request of `step`, marked as its service marks
    /// its answers.
    pub(crate) fn answer(step: SignInStep, status: StatusCode, body: impl Into<Vec<u8>>) -> Self {
        let mut headers = HeaderMap::new();
        if step == SignInStep::MachineIdentity {
            headers.insert("metadata-flavor", HeaderValue::from_static("Google"));
        }
        Self {
            step,
            reply: Reply::Answers {
                status,
                headers,
                body: body.into(),
            },
        }
    }

    /// The metadata server's grant of the token `value`, which lasts `expires_in` seconds.
    pub(crate) fn machine_token(value: &str, expires_in: u64) -> Self {
        let body = json!({
            "access_token": value,
            "expires_in": expires_in,
            "token_type": "Bearer",
        });
        Self::answer(
            SignInStep::MachineIdentity,
            StatusCode::OK,
            body.to_string(),
        )
    }

    /// The IAM service's grant of the token `value`, which it accepts until `expires`.
    pub(crate) fn account_token(value: &str, expires: Timestamp) -> Self {
        let body = json!({
            "accessToken": value,
            "expireTime": expires.to_rfc3339(),
        });
        Self::answer(SignInStep::ServiceAccount, StatusCode::OK, body.to_string())
    }

    pub(crate) fn failure(step: SignInStep, error: SignInError) -> Self {
        Self {
            step,
            reply: Reply::Fails(error),
        }
    }

    pub(crate) fn stall(step: SignInStep) -> Self {
        Self {
            step,
            reply: Reply::Stalls,
        }
    }
}

/// One request as its service received it.
#[derive(Debug)]
pub(crate) struct Received {
    pub(crate) step: SignInStep,
    pub(crate) request: http::Request<Bytes>,
}

/// Both sign-in services, which answer the requests a test expects in their order.
pub(crate) struct ScriptedServices {
    expected: Mutex<VecDeque<Expected>>,
    received: Mutex<Vec<Received>>,
}

impl ScriptedServices {
    pub(crate) fn expecting(expected: impl IntoIterator<Item = Expected>) -> StdArc<Self> {
        StdArc::new(Self {
            expected: Mutex::new(expected.into_iter().collect()),
            received: Mutex::new(Vec::new()),
        })
    }

    /// Takes the requests that arrived so far.
    pub(crate) fn received(&self) -> Vec<Received> {
        std::mem::take(&mut *self.received.lock())
    }

    /// How many expected requests have not arrived yet.
    pub(crate) fn outstanding(&self) -> usize {
        self.expected.lock().len()
    }
}

impl std::fmt::Debug for ScriptedServices {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ScriptedServices")
    }
}

#[async_trait]
impl SignInServices for ScriptedServices {
    async fn send(
        &self,
        step: SignInStep,
        request: http::Request<Bytes>,
    ) -> Result<Answer, SignInFailure> {
        self.received.lock().push(Received { step, request });
        let expected = self.expected.lock().pop_front();
        let Expected {
            step: expected_step,
            reply,
        } = expected.expect("the test expects this sign-in request");
        assert_eq!(
            step, expected_step,
            "the requests arrive in the test's order"
        );
        match reply {
            Reply::Answers {
                status,
                headers,
                body,
            } => Ok(Answer {
                status,
                headers,
                body: Zeroizing::new(body),
                received_at: actual_utc_now(),
            }),
            Reply::Fails(error) => Err(error.into()),
            Reply::Stalls => pending().await,
        }
    }
}
