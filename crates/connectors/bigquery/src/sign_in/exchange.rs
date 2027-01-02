//! The two requests that bring a BigQuery client the token of its service account.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The fixed address and the access scopes of each request, sending it to Google and
//!   reading its answer whole within a bound, judging the answer before the sign-in library reads
//!   it, and the token both requests end with.
//! - **Depends on.** `reqsign-google` for what the two requests and their answers say, the
//!   connector contract's HTTP client, bounded body and deadlines, and the emitter host's record
//!   of a sign-in.
//! - **Must not know.** When a token is renewed, which emitters share it, or BigQuery's own
//!   requests.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the exchange of a machine's identity for a service account's token"
    )
)]

use std::{fmt, future::Future};

use async_trait::async_trait;
use bytes::Bytes;
use nervix_connector::{
    BodyChunk, BoundedBody, ConfiguredDeadline, EmitterHost, physical_time::actual_utc_now,
};
use nervix_connector_bigquery_declarations::ServiceAccountEmail;
use nervix_models::{BIGQUERY_SIGN_IN_REPLY_BYTES, SignInOutcome, SignInStep, Timestamp};
use nervix_primitives::{
    sync::{Arc, StdArc, blocking::OnceLock},
    task::consume_budget,
    time::{Instant, timeout_at},
};
use nervix_recovery::Discarded as _;
use reqsign_core::{
    Context, ErrorKind, GrantCredential as _, HttpSend, ProvideCredential as _,
    SigningCredential as _,
};
use reqsign_google::{
    Credential, ServiceAccountImpersonationGrant, ServiceAccountImpersonationGranter,
    VmMetadataCredentialProvider,
};
use reqwest::{
    Client as HttpClient, StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde::Deserialize;
use zeroize::{Zeroize as _, Zeroizing};

use super::{
    failure::{SignInError, SignInFailure},
    renewal::GrantedToken,
};
use crate::config::AccessToken;

/// The host name of Google's metadata server, which every machine on Google Cloud resolves to a
/// link-local address of its own.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Google's documented name of its metadata server")
)]
const METADATA_HOST: &str = "metadata.google.internal";

/// The host name of the IAM Credentials API, which issues service accounts' tokens.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Google's documented name of its IAM Credentials API")
)]
const IAM_CREDENTIALS_HOST: &str = "iamcredentials.googleapis.com";

/// What the machine's own token allows, which is what asking the IAM service for the account's
/// token takes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the OAuth scope Google documents for generateAccessToken"
    )
)]
const MACHINE_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

/// What the account's token allows: reading a table's description and appending rows. The
/// account's own permissions narrow it further.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the narrowest OAuth scopes Google documents for tables.get and AppendRows"
    )
)]
const ACCOUNT_SCOPES: [&str; 2] = [
    "https://www.googleapis.com/auth/bigquery.insertdata",
    "https://www.googleapis.com/auth/bigquery.readonly",
];

/// The mark Google's metadata server puts on its answers, so that a client can tell them from
/// those of another service at the same address.
const METADATA_FLAVOR: HeaderName = HeaderName::from_static("metadata-flavor");
const METADATA_FLAVOR_GOOGLE: HeaderValue = HeaderValue::from_static("Google");

/// An answer of one of Google's sign-in services, read whole. Its body can hold a token, so it is
/// cleared from memory once it has been read.
pub(crate) struct Answer {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    pub(crate) body: Zeroizing<Vec<u8>>,
    pub(crate) received_at: Timestamp,
}

/// The seconds a machine token's answer says it lasts.
///
/// The sign-in library adds them to the current time and panics when the sum leaves its calendar.
/// Seconds that fit 32 bits end within 137 years, so no answer that is read as this gets there.
#[derive(Deserialize)]
struct StatedLifetime {
    #[serde(rename = "expires_in")]
    _seconds: u32,
}

impl Answer {
    /// Hands the answer to the sign-in library once it is the service's own and says nothing the
    /// library cannot take.
    fn judged(self, step: SignInStep) -> Result<http::Response<Bytes>, SignInFailure> {
        let Self {
            status,
            headers,
            body,
            received_at,
        } = self;
        if status != StatusCode::OK {
            return Err(SignInFailure::of_answer(
                step,
                status,
                &headers,
                &body,
                received_at,
            ));
        }
        match step {
            SignInStep::MachineIdentity => {
                if headers.get(METADATA_FLAVOR) != Some(&METADATA_FLAVOR_GOOGLE) {
                    return Err(SignInError::AnotherService { step }.into());
                }
                if serde_json::from_slice::<StatedLifetime>(&body).is_err() {
                    return Err(SignInError::Malformed { step }.into());
                }
            }
            // Its expiry is an instant the library parses and refuses itself.
            SignInStep::ServiceAccount => {}
        }
        Ok(http::Response::new(Bytes::from_owner(body)))
    }
}

/// How a sign-in reaches the two services it asks.
///
/// A client uses [`GoogleServices`]. Tests script the answers instead, because nothing but Google
/// can answer under these addresses.
#[async_trait]
pub(crate) trait SignInServices: fmt::Debug + Send + Sync + 'static {
    /// Sends `request` to the service that answers `step` and reads its answer.
    async fn send(
        &self,
        step: SignInStep,
        request: http::Request<Bytes>,
    ) -> Result<Answer, SignInFailure>;
}

/// Google's own sign-in services, reached through the node's resolver and outward TLS policy.
///
/// A client's emitters never run two exchanges at once, so it has at most one connection to each
/// service at a time.
#[derive(Debug)]
pub(crate) struct GoogleServices {
    client: HttpClient,
    connect_timeout: ConfiguredDeadline,
    timeout: ConfiguredDeadline,
}

impl GoogleServices {
    /// The services as `client` reaches them, which bounds each request by the same two deadlines.
    pub(crate) fn new(
        client: HttpClient,
        connect_timeout: ConfiguredDeadline,
        timeout: ConfiguredDeadline,
    ) -> Self {
        Self {
            client,
            connect_timeout,
            timeout,
        }
    }

    /// Why `step` got no answer, or only a part of one.
    fn unanswered(&self, step: SignInStep, cause: reqwest::Error) -> SignInFailure {
        let error = if !cause.is_timeout() {
            SignInError::Unreachable { step }
        } else if cause.is_connect() {
            SignInError::TimedOut(self.connect_timeout.elapsed(connection_to(step)))
        } else {
            SignInError::TimedOut(self.timeout.elapsed(request_to(step)))
        };
        SignInFailure::of_request(error, cause)
    }

    async fn read(
        &self,
        step: SignInStep,
        response: &mut reqwest::Response,
        body: &mut BoundedBody,
    ) -> Result<(), SignInFailure> {
        loop {
            consume_budget().await;
            let chunk = match response.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(()),
                Err(cause) => return Err(self.unanswered(step, cause)),
            };
            match body.take(&chunk) {
                BodyChunk::Taken => {}
                BodyChunk::PastBound => {
                    return Err(SignInError::TooLarge {
                        step,
                        limit: BIGQUERY_SIGN_IN_REPLY_BYTES,
                    }
                    .into());
                }
            }
        }
    }
}

#[async_trait]
impl SignInServices for GoogleServices {
    async fn send(
        &self,
        step: SignInStep,
        request: http::Request<Bytes>,
    ) -> Result<Answer, SignInFailure> {
        if !is_addressed_to(step, request.uri()) {
            return Err(SignInError::Misdirected { step }.into());
        }
        let request = match reqwest::Request::try_from(request) {
            Ok(request) => request,
            Err(cause) => {
                return Err(SignInFailure::of_request(
                    SignInError::Misdirected { step },
                    cause,
                ));
            }
        };
        let mut response = match self.client.execute(request).await {
            Ok(response) => response,
            Err(cause) => return Err(self.unanswered(step, cause)),
        };
        let received_at = actual_utc_now();
        let status = response.status();
        let headers = response.headers().clone();
        let mut body = BoundedBody::empty(BIGQUERY_SIGN_IN_REPLY_BYTES, None);
        let read = self.read(step, &mut response, &mut body).await;
        // An answer that broke off can hold a token too, so its part is cleared as well.
        let body = Zeroizing::new(body.into_read().bytes);
        read?;
        Ok(Answer {
            status,
            headers,
            body,
            received_at,
        })
    }
}

/// Whether `uri` is at the one address `step` may be sent to. The address follows from nothing a
/// statement or the node's environment says, so a token can go nowhere else.
fn is_addressed_to(step: SignInStep, uri: &http::Uri) -> bool {
    let (scheme, host) = match step {
        SignInStep::MachineIdentity => ("http", METADATA_HOST),
        SignInStep::ServiceAccount => ("https", IAM_CREDENTIALS_HOST),
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    uri.scheme_str() == Some(scheme) && authority.as_str() == host
}

/// The wait for a connection to the service of `step`, as the error of one that took too long
/// names it.
fn connection_to(step: SignInStep) -> &'static str {
    match step {
        SignInStep::MachineIdentity => "the connection to Google's metadata server",
        SignInStep::ServiceAccount => "the connection to Google's IAM service",
    }
}

/// The request to the service of `step`, as the error of one that took too long names it.
fn request_to(step: SignInStep) -> &'static str {
    match step {
        SignInStep::MachineIdentity => "the request to Google's metadata server",
        SignInStep::ServiceAccount => "the request to Google's IAM service",
    }
}

/// Sends the request of one step for the sign-in library, and keeps why it brought no token.
///
/// The library replaces what this fails with by an error of its own, so the failure is kept here.
#[derive(Debug, Clone)]
struct StepSender {
    step: SignInStep,
    services: StdArc<dyn SignInServices>,
    failure: Arc<OnceLock<SignInFailure>>,
}

impl StepSender {
    fn new(step: SignInStep, services: &StdArc<dyn SignInServices>) -> Self {
        Self {
            step,
            services: StdArc::clone(services),
            failure: Arc::new(OnceLock::new()),
        }
    }

    /// The library's view of the world: it can send this step's request and nothing else. It
    /// reads no file, environment variable or local sign-in.
    fn context(&self) -> Context {
        Context::new().with_http_send(self.clone())
    }

    /// Why the library got no token: what the request failed with, or what was wrong with the
    /// token in an answer that arrived. The library's own error is dropped, because it can quote
    /// the answer.
    fn failure(&self, refused: Option<ErrorKind>) -> SignInFailure {
        let step = self.step;
        match self.failure.get() {
            Some(failure) => failure.clone(),
            None if refused == Some(ErrorKind::CredentialInvalid) => {
                SignInError::Expired { step }.into()
            }
            None => SignInError::Malformed { step }.into(),
        }
    }
}

impl HttpSend for StepSender {
    async fn http_send(
        &self,
        request: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        let answered = self.services.send(self.step, request).await;
        let judged = match answered {
            Ok(answer) => answer.judged(self.step),
            Err(failure) => Err(failure),
        };
        match judged {
            Ok(response) => Ok(response),
            Err(failure) => {
                self.failure
                    .set(failure)
                    .discarded("the step's first failure already says why it brought no token");
                Err(reqsign_core::Error::unexpected(
                    "the service sent no usable answer",
                ))
            }
        }
    }
}

/// The token of the machine's own service account. It is sent to the IAM service alone and is
/// cleared from memory once the exchange has ended.
struct MachineToken(Credential);

impl Drop for MachineToken {
    fn drop(&mut self) {
        if let Some(token) = &mut self.0.token {
            token.access_token.zeroize();
        }
    }
}

/// Exchanges the machine's own identity for a token of the client's service account.
pub(crate) struct SignInExchange {
    services: StdArc<dyn SignInServices>,
    machine: VmMetadataCredentialProvider,
    account: ServiceAccountImpersonationGranter,
    timeout: ConfiguredDeadline,
}

impl SignInExchange {
    /// An exchange for `account`, whose requests go to `services` and have `timeout` together.
    pub(crate) fn new(
        account: &ServiceAccountEmail,
        services: StdArc<dyn SignInServices>,
        timeout: ConfiguredDeadline,
    ) -> Self {
        // The address and the scope are written out, because the library otherwise takes them
        // from environment variables.
        let machine = VmMetadataCredentialProvider::new()
            .with_endpoint(METADATA_HOST)
            .with_scope(MACHINE_SCOPE);
        let grant = ServiceAccountImpersonationGrant::new(account.as_str(), ACCOUNT_SCOPES);
        Self {
            services,
            machine,
            account: ServiceAccountImpersonationGranter::new(grant),
            timeout,
        }
    }

    /// Signs in once, by `deadline`: asks the metadata server for the machine's own token and, as
    /// the machine, the IAM service for the account's. `host` records each of the two requests.
    pub(crate) async fn run(
        &self,
        host: &EmitterHost,
        deadline: Instant,
    ) -> Result<GrantedToken, SignInFailure> {
        let machine = self
            .carry_out(
                host,
                SignInStep::MachineIdentity,
                deadline,
                self.machine_token(),
            )
            .await?;
        self.carry_out(
            host,
            SignInStep::ServiceAccount,
            deadline,
            self.account_token(&machine),
        )
        .await
    }

    /// Waits for `request`, the request of `step`, until `deadline`, and records how it ended.
    async fn carry_out<T>(
        &self,
        host: &EmitterHost,
        step: SignInStep,
        deadline: Instant,
        request: impl Future<Output = Result<T, SignInFailure>>,
    ) -> Result<T, SignInFailure> {
        let attempt = host.begin_sign_in(step);
        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "enforces the BigQuery client's configured timeout_ms deadline on both \
                          requests of a sign-in together"
            )
        )]
        let answered = timeout_at(deadline, request).await;
        let outcome = match answered {
            Ok(outcome) => outcome,
            Err(_) => Err(SignInError::TimedOut(self.timeout.elapsed(request_to(step))).into()),
        };
        attempt.finish(match &outcome {
            Ok(_) => SignInOutcome::Succeeded,
            Err(failure) => failure.outcome(),
        });
        outcome
    }

    async fn machine_token(&self) -> Result<MachineToken, SignInFailure> {
        let step = SignInStep::MachineIdentity;
        let sender = StepSender::new(step, &self.services);
        let provided = self.machine.provide_credential(&sender.context()).await;
        let machine = match provided {
            Ok(Some(credential)) => MachineToken(credential),
            Ok(None) => return Err(sender.failure(None)),
            Err(error) => return Err(sender.failure(Some(error.kind()))),
        };
        let sendable = machine
            .0
            .token
            .as_ref()
            .is_some_and(|token| AccessToken::is_header_safe(&token.access_token));
        if !sendable {
            return Err(SignInError::Malformed { step }.into());
        }
        // The library sends the second request only with a token that outlasts it.
        let needed_until = self.account.required_valid_until(&machine.0, None);
        if !machine.0.is_valid_at(needed_until) {
            return Err(SignInError::Expired { step }.into());
        }
        Ok(machine)
    }

    async fn account_token(&self, machine: &MachineToken) -> Result<GrantedToken, SignInFailure> {
        let step = SignInStep::ServiceAccount;
        let sender = StepSender::new(step, &self.services);
        // Without a lifetime in the request, Google grants its default of one hour.
        let granted = self
            .account
            .grant_credential(&sender.context(), &machine.0, None)
            .await;
        let granted = match granted {
            Ok(credential) => credential.token,
            Err(error) => return Err(sender.failure(Some(error.kind()))),
        };
        let Some(token) = granted else {
            return Err(SignInError::Malformed { step }.into());
        };
        // The text now belongs to a token of our own, which clears it from memory.
        let value = AccessToken::granted(token.access_token);
        let (Some(value), Some(expires)) = (value, token.expires_at) else {
            return Err(SignInError::Malformed { step }.into());
        };
        let Ok(expires) = Timestamp::try_from(expires.as_system_time()) else {
            return Err(SignInError::Malformed { step }.into());
        };
        Ok(GrantedToken { value, expires })
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the exchange over every kind of answer")
)]
mod properties;
#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the exchange over scripted services")
)]
mod tests;
