//! Outside the layer order: how the front's services answer.
//!
//! - **Owns.** What each machine and account may do, issuing and checking tokens, and the HTTP
//!   answers of the machines' metadata servers, the IAM Credentials API and BigQuery's table lookup.
//! - **Depends on.** The local BigQuery service for the tables themselves, hyper's messages and
//!   maintained parsers for JSON, queries and percent-encoding.
//! - **Must not know.** How connections arrive, or how an append is relayed.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    time::{Duration, SystemTime},
};

use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::big_query_write_client::BigQueryWriteClient;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    header::{
        AUTHORIZATION, CONTENT_TYPE, HOST, HeaderMap, HeaderName, HeaderValue, LOCATION, RETRY_AFTER,
    },
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task::consume_budget,
    time::Instant,
};
use percent_encoding::percent_decode_str;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::{body::Body, transport::Channel};
use url::form_urlencoded;

use super::{
    record::{AccountRequest, IssuedToken, Record},
    service::{Fault, SCOPE_STORAGE_READ, Service},
};
use crate::bigquery::{RestClient, TOKEN};

const MACHINE_TOKEN_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";
const ACCOUNT_PATH_PREFIX: &str = "/v1/projects/-/serviceAccounts/";
const ACCOUNT_TOKEN_METHOD: &str = ":generateAccessToken";

/// The header that marks a request to, and an answer from, the metadata server.
const METADATA_FLAVOR: HeaderName = HeaderName::from_static("metadata-flavor");
const METADATA_FLAVOR_VALUE: HeaderValue = HeaderValue::from_static("Google");
const FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");

/// The largest sign-in request the stand-ins read.
const MAX_REQUEST_BYTES: usize = 64 * 1024;

/// How much of its machine's token a metadata server still gives out. With less than that left it
/// gets a new one, as Google documents.
const MACHINE_TOKEN_REUSE: Duration = Duration::from_secs(300);

/// What a service account may do with the scenario's tables. Google keeps the two permissions of a
/// writer apart, so an account can have the first one alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableAccess {
    /// `bigquery.tables.get`: read what a table looks like.
    Describe,
    /// `bigquery.tables.updateData` as well: append rows to it.
    DescribeAndAppend,
}

impl TableAccess {
    fn permits(self, service: Service) -> bool {
        match service {
            Service::BigQuery => true,
            Service::BigQueryStorage => self == Self::DescribeAndAppend,
            Service::Metadata | Service::IamCredentials => false,
        }
    }
}

/// One machine of Google Cloud, which has a metadata server of its own.
#[derive(Default)]
pub(super) struct Machine {
    /// The service accounts the machine may act as.
    pub(super) usable_accounts: BTreeSet<String>,
    /// The token its metadata server got last.
    token: Option<String>,
}

pub(super) struct FrontInner {
    pub(super) machine_lifetime: Duration,
    pub(super) account_lifetime: Duration,
    /// The machines by their names, all of them from the start.
    pub(super) machines: BTreeMap<String, Machine>,
    /// What each service account may do with the scenario's tables. One that is missing here may do
    /// nothing with them.
    pub(super) table_access: BTreeMap<String, TableAccess>,
    pub(super) record: Record,
}

impl FrontInner {
    pub(super) fn machine(&mut self, name: &str) -> &mut Machine {
        let Some(machine) = self.machines.get_mut(name) else {
            panic!("the front was started without a machine '{name}'");
        };
        machine
    }

    /// The token the metadata server of `machine` gives out again, when enough of it is left.
    fn reusable_token(&mut self, machine: &str) -> Option<IssuedToken> {
        let value = self.machine(machine).token.clone()?;
        let token = self.record.token(&value)?;
        let left = token.expires.saturating_duration_since(Instant::now());
        (!token.revoked && left > MACHINE_TOKEN_REUSE).then(|| token.clone())
    }
}

pub(super) struct FrontState {
    /// Tells this front's tokens and answers from those of every other scenario.
    pub(super) tag: String,
    /// Where an answer that sends its client elsewhere points.
    pub(super) decoy: SocketAddr,
    pub(super) rest: RestClient,
    pub(super) writer: BigQueryWriteClient<Channel>,
    pub(super) faults: watch::Sender<BTreeMap<Service, Fault>>,
    pub(super) inner: Mutex<FrontInner>,
}

/// Why a service did not admit a request's token.
pub(super) enum Refusal {
    /// There is no valid token: none was sent, or it has expired or was revoked.
    Unauthenticated,
    /// The token is valid for none of the scopes the service accepts.
    Scope,
    /// The account lacks the permission on the scenario's tables that the request needs.
    Permission { account: String },
}

/// The body of a request to act as an account.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountTokenRequest {
    scope: Vec<String>,
    #[serde(default)]
    delegates: Vec<String>,
    #[serde(default)]
    lifetime: Option<String>,
}

impl FrontState {
    pub(super) fn violation(&self, text: impl Into<String>) {
        self.inner.lock().record.violations.push(text.into());
    }

    /// The fault `service` answers with now. A held request waits here until the repair.
    pub(super) async fn fault(&self, service: Service) -> Option<Fault> {
        self.fault_other_than(service, Fault::Held).await
    }

    /// The fault a new connection to `service` meets now. A held handshake waits here until the
    /// repair.
    pub(super) async fn connection_fault(&self, service: Service) -> Option<Fault> {
        self.fault_other_than(service, Fault::HandshakeHeld).await
    }

    /// Waits until a new connection to `service` meets a fault, which no request on an open one
    /// would notice.
    pub(super) async fn until_connections_break(&self, service: Service) {
        let mut faults = self.faults.subscribe();
        loop {
            consume_budget().await;
            let fault = faults.borrow_and_update().get(&service).copied();
            if fault.is_some_and(Fault::breaks_connections) || faults.changed().await.is_err() {
                return;
            }
        }
    }

    async fn fault_other_than(&self, service: Service, held: Fault) -> Option<Fault> {
        let mut faults = self.faults.subscribe();
        loop {
            consume_budget().await;
            let fault = faults.borrow_and_update().get(&service).copied();
            if fault != Some(held) {
                return fault;
            }
            if faults.changed().await.is_err() {
                return None;
            }
        }
    }

    /// Issue `machine` a token of its own, or one that acts as the account `acts_as`, which stays
    /// valid for `lifetime`.
    fn issue(
        &self,
        machine: &str,
        acts_as: Option<String>,
        scopes: BTreeSet<String>,
        lifetime: Duration,
    ) -> IssuedToken {
        let mut inner = self.inner.lock();
        let issued = Instant::now();
        let name = match acts_as {
            None => "machine",
            Some(_) => "account",
        };
        // Google's own tokens start this way, hold dots, and often end in a run of them.
        let value = format!(
            "{SECRET_PREFIX}{name}-{}-{}........",
            self.tag,
            inner.record.tokens.len()
        );
        let token = IssuedToken {
            value,
            machine: machine.to_owned(),
            acts_as,
            scopes,
            issued,
            expires: issued
                .checked_add(lifetime)
                .assured("a fixture's token lives for hours at most"),
            revoked: false,
        };
        inner.record.tokens.push(token.clone());
        token
    }

    /// Check the token a request to `service` carries, as Google does: that it is one of its own, is
    /// still valid, covers the service, and acts as an account that may use the tables.
    pub(super) fn admit(
        &self,
        service: Service,
        bearer: Option<&str>,
    ) -> Result<IssuedToken, Refusal> {
        let Some(bearer) = bearer else {
            self.violation(format!("a request to the {service} carried no token"));
            return Err(Refusal::Unauthenticated);
        };
        let mut inner = self.inner.lock();
        let Some(token) = inner.record.token(bearer).cloned() else {
            inner.record.violations.push(format!(
                "a request to the {service} carried a token Google never issued"
            ));
            return Err(Refusal::Unauthenticated);
        };
        if !service.may_see(token.kind()) {
            inner.record.violations.push(format!(
                "the {service} was shown a token of the wrong kind: {:?}",
                token.kind()
            ));
            return Err(Refusal::Unauthenticated);
        }
        if token.revoked || Instant::now() >= token.expires {
            return Err(Refusal::Unauthenticated);
        }
        let covered = service
            .accepted_scopes()
            .iter()
            .any(|scope| token.scopes.contains(*scope));
        if !covered {
            return Err(Refusal::Scope);
        }
        if let Some(account) = &token.acts_as {
            let permitted = inner
                .table_access
                .get(account)
                .is_some_and(|access| access.permits(service));
            if !permitted {
                return Err(Refusal::Permission {
                    account: account.clone(),
                });
            }
        }
        Ok(token)
    }

    /// The text of a refusal, with the mark no log, description or metric may repeat.
    pub(super) fn answer_text(&self, text: &str) -> String {
        format!("{text} {ANSWER_MARK}{}", self.tag)
    }

    pub(super) async fn respond(
        state: &Arc<Self>,
        request: Request<Incoming>,
        entry: Entry,
    ) -> Response<Body> {
        if request.uri().to_string().contains(SECRET_PREFIX) {
            state.violation("a token was part of a URL");
        }
        match (entry, requested_service(&request)) {
            (Entry::Machine(machine), Some(Service::Metadata)) => {
                state.machine_token(&machine, &request).await
            }
            (Entry::Https, Some(Service::IamCredentials)) => state.account_token(request).await,
            (Entry::Https, Some(Service::BigQuery)) => state.describe_table(&request).await,
            (Entry::Https, Some(Service::BigQueryStorage)) => {
                Self::append_rows(state, request).await
            }
            (Entry::Machine(_) | Entry::Https, _) => {
                state.violation(format!(
                    "a request named no service of this address: {} {}",
                    request.method(),
                    request.uri()
                ));
                empty(StatusCode::MISDIRECTED_REQUEST)
            }
        }
    }

    /// The one answer of the metadata server of `machine`: a token of the machine's own service
    /// account.
    async fn machine_token(&self, machine: &str, request: &Request<Incoming>) -> Response<Body> {
        let headers = request.headers();
        if headers.contains_key(AUTHORIZATION) || headers.contains_key(FORWARDED_FOR) {
            self.violation("the metadata server was sent a header it must not get");
        }
        if headers.get(METADATA_FLAVOR) != Some(&METADATA_FLAVOR_VALUE) {
            self.violation("a request to the metadata server was not marked as one");
            return empty(StatusCode::FORBIDDEN);
        }
        if request.method() != Method::GET || request.uri().path() != MACHINE_TOKEN_PATH {
            self.violation(format!(
                "the metadata server was asked for {} {}",
                request.method(),
                request.uri()
            ));
            return empty(StatusCode::NOT_FOUND);
        }
        let mut scopes = BTreeSet::new();
        let query = request.uri().query().unwrap_or_default();
        for (name, value) in form_urlencoded::parse(query.as_bytes()) {
            if name != "scopes" {
                self.violation(format!("the metadata server was sent the parameter {name}"));
                continue;
            }
            scopes.extend(value.split(',').map(ToOwned::to_owned));
        }
        let fault = self.fault(Service::Metadata).await;
        let mut answer = match fault {
            Some(Fault::Unavailable) => text(
                StatusCode::SERVICE_UNAVAILABLE,
                self.answer_text("The metadata server is in maintenance."),
            ),
            Some(Fault::Throttled { retry_after }) => asking_to_wait(
                text(
                    StatusCode::TOO_MANY_REQUESTS,
                    self.answer_text("Too many requests."),
                ),
                retry_after,
            ),
            Some(Fault::NoMachineAccount) => text(
                StatusCode::NOT_FOUND,
                self.answer_text("The requested service account is not attached."),
            ),
            Some(Fault::SentElsewhere) => self.pointing_at_the_decoy(),
            Some(
                Fault::Truncated
                | Fault::Expired
                | Fault::Unmarked
                | Fault::NarrowScopes
                | Fault::Held
                | Fault::HandshakeHeld
                | Fault::Untrusted
                | Fault::EndsConnection
                | Fault::NoSuchAccount,
            )
            | None => {
                let token = self.current_machine_token(machine, scopes, fault);
                let left = token.expires.saturating_duration_since(Instant::now());
                let body = json!({
                    "access_token": token.value,
                    "expires_in": left.as_secs(),
                    "token_type": "Bearer",
                });
                success(&body, fault)
            }
        };
        if fault != Some(Fault::Unmarked) {
            answer
                .headers_mut()
                .insert(METADATA_FLAVOR, METADATA_FLAVOR_VALUE);
        }
        answer
    }

    /// The token the metadata server of `machine` gives out now: the one it has while enough of it
    /// is left, or else a new one.
    fn current_machine_token(
        &self,
        machine: &str,
        scopes: BTreeSet<String>,
        fault: Option<Fault>,
    ) -> IssuedToken {
        if fault == Some(Fault::Expired) {
            return self.issue(machine, None, scopes, Duration::ZERO);
        }
        if fault == Some(Fault::NarrowScopes) {
            let scopes = BTreeSet::from([SCOPE_STORAGE_READ.to_owned()]);
            return self.issue(machine, None, scopes, MACHINE_TOKEN_REUSE);
        }
        let lifetime = {
            let mut inner = self.inner.lock();
            if let Some(token) = inner.reusable_token(machine) {
                return token;
            }
            inner.machine_lifetime
        };
        let token = self.issue(machine, None, scopes, lifetime);
        self.inner.lock().machine(machine).token = Some(token.value.clone());
        token
    }

    /// An answer that sends its client to an address nobody may connect to. `307` has the client
    /// send the same request again, its body included.
    fn pointing_at_the_decoy(&self) -> Response<Body> {
        let mut response = empty(StatusCode::TEMPORARY_REDIRECT);
        let location = format!("http://{}/", self.decoy);
        response.headers_mut().insert(
            LOCATION,
            HeaderValue::try_from(location).assured("a socket address is valid in a header"),
        );
        response
    }

    /// The IAM Credentials API's one answer: a token of the account the request names.
    async fn account_token(&self, request: Request<Incoming>) -> Response<Body> {
        let (parts, body) = request.into_parts();
        let account = parts
            .uri
            .path()
            .strip_prefix(ACCOUNT_PATH_PREFIX)
            .and_then(|rest| rest.strip_suffix(ACCOUNT_TOKEN_METHOD));
        let Some(account) = account.filter(|_| parts.method == Method::POST) else {
            self.violation(format!(
                "the IAM service was asked for {} {}",
                parts.method, parts.uri
            ));
            return empty(StatusCode::NOT_FOUND);
        };
        let account = percent_decode_str(account).decode_utf8_lossy().into_owned();
        let bearer = bearer(&parts.headers);
        let asked = match Limited::new(body, MAX_REQUEST_BYTES).collect().await {
            Ok(collected) => {
                serde_json::from_slice::<AccountTokenRequest>(&collected.to_bytes()).ok()
            }
            Err(_) => None,
        };
        let Some(asked) = asked else {
            self.violation("the IAM service could not read a request to act as an account");
            return google_error(
                StatusCode::BAD_REQUEST,
                "INVALID_ARGUMENT",
                &self.answer_text("Invalid JSON payload received."),
                &ErrorReason::Unstated,
            );
        };
        let index = {
            let mut inner = self.inner.lock();
            inner.record.account_requests.push(AccountRequest {
                account: account.clone(),
                scopes: asked.scope.clone(),
                delegates: asked.delegates,
                lifetime: asked.lifetime,
                granted: None,
            });
            inner
                .record
                .account_requests
                .len()
                .checked_sub(1)
                .assured("the request was just recorded")
        };
        let answer = self
            .account_token_answer(&account, bearer.as_deref(), asked.scope)
            .await;
        let mut inner = self.inner.lock();
        if let Some(request) = inner.record.account_requests.get_mut(index) {
            request.granted = Some(answer.status() == StatusCode::OK);
        }
        answer
    }

    async fn account_token_answer(
        &self,
        account: &str,
        bearer: Option<&str>,
        scopes: Vec<String>,
    ) -> Response<Body> {
        let fault = self.fault(Service::IamCredentials).await;
        match fault {
            Some(Fault::Unavailable) => {
                return google_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "UNAVAILABLE",
                    &self.answer_text("The service is currently unavailable."),
                    &ErrorReason::Unstated,
                );
            }
            Some(Fault::Throttled { retry_after }) => {
                return asking_to_wait(
                    google_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "RESOURCE_EXHAUSTED",
                        &self.answer_text("Quota exceeded for generating access tokens."),
                        &ErrorReason::Detailed("RATE_LIMIT_EXCEEDED"),
                    ),
                    retry_after,
                );
            }
            Some(Fault::SentElsewhere) => return self.pointing_at_the_decoy(),
            Some(Fault::NoSuchAccount) => {
                return google_error(
                    StatusCode::NOT_FOUND,
                    "NOT_FOUND",
                    &self.answer_text(&format!("Not found; Gaia id not found for {account}")),
                    &ErrorReason::Unstated,
                );
            }
            Some(
                Fault::HandshakeHeld
                | Fault::Untrusted
                | Fault::EndsConnection
                | Fault::Held
                | Fault::Truncated
                | Fault::Expired
                | Fault::Unmarked
                | Fault::NarrowScopes
                | Fault::NoMachineAccount,
            )
            | None => {}
        }
        let machine = match self.admit(Service::IamCredentials, bearer) {
            Ok(machine) => machine,
            Err(refusal) => return self.rest_refusal(Service::IamCredentials, &refusal),
        };
        let lifetime = {
            let mut inner = self.inner.lock();
            let lifetime = inner.account_lifetime;
            let usable = &inner.machine(&machine.machine).usable_accounts;
            usable.contains(account).then_some(lifetime)
        };
        let Some(lifetime) = lifetime else {
            return google_error(
                StatusCode::FORBIDDEN,
                "PERMISSION_DENIED",
                &self.answer_text(
                    "Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it \
                     may not exist).",
                ),
                &ErrorReason::Detailed("IAM_PERMISSION_DENIED"),
            );
        };
        let now = SystemTime::now();
        let expires = match fault {
            Some(Fault::Expired) => now.checked_sub(Duration::from_secs(1)),
            _ => now.checked_add(lifetime),
        }
        .assured("a fixture's token expires within hours of now");
        let token = self.issue(
            &machine.machine,
            Some(account.to_owned()),
            scopes.into_iter().collect(),
            lifetime,
        );
        let body = json!({
            "accessToken": token.value,
            "expireTime": humantime::format_rfc3339_nanos(expires).to_string(),
        });
        success(&body, fault)
    }

    /// A refusal as a REST service of Google's words it.
    fn rest_refusal(&self, service: Service, refusal: &Refusal) -> Response<Body> {
        let listed = service == Service::BigQuery;
        match refusal {
            Refusal::Unauthenticated => google_error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                &self.answer_text("Request had invalid authentication credentials."),
                &if listed {
                    ErrorReason::Listed("authError")
                } else {
                    ErrorReason::Detailed("ACCESS_TOKEN_EXPIRED")
                },
            ),
            Refusal::Scope => google_error(
                StatusCode::FORBIDDEN,
                "PERMISSION_DENIED",
                &self.answer_text("Request had insufficient authentication scopes."),
                &if listed {
                    ErrorReason::Listed("insufficientPermissions")
                } else {
                    ErrorReason::Detailed("ACCESS_TOKEN_SCOPE_INSUFFICIENT")
                },
            ),
            Refusal::Permission { account } => google_error(
                StatusCode::FORBIDDEN,
                "PERMISSION_DENIED",
                &self.answer_text(&format!(
                    "Access Denied: the {service} does not let {account} describe the table."
                )),
                &ErrorReason::Listed("accessDenied"),
            ),
        }
    }

    /// BigQuery's answer to a table lookup, which the local service gives.
    async fn describe_table(&self, request: &Request<Incoming>) -> Response<Body> {
        let path = request.uri().path();
        let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let is_lookup = matches!(
            segments.as_slice(),
            ["bigquery", "v2", "projects", _, "datasets", _, "tables", _]
        );
        if request.method() != Method::GET || !is_lookup {
            self.violation(format!(
                "BigQuery was asked for {} {}",
                request.method(),
                request.uri()
            ));
            return empty(StatusCode::NOT_FOUND);
        }
        {
            let mut inner = self.inner.lock();
            inner.record.lookups = inner
                .record
                .lookups
                .checked_add(1)
                .assured("a scenario describes far fewer than 2^64 tables");
        }
        match self.fault(Service::BigQuery).await {
            // These meet only new connections, and this one is open.
            None | Some(Fault::HandshakeHeld | Fault::Untrusted | Fault::EndsConnection) => {}
            Some(Fault::Throttled { retry_after }) => {
                return asking_to_wait(
                    google_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "RESOURCE_EXHAUSTED",
                        &self.answer_text("Exceeded rate limits."),
                        &ErrorReason::Listed("rateLimitExceeded"),
                    ),
                    retry_after,
                );
            }
            Some(_) => {
                return google_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "UNAVAILABLE",
                    &self.answer_text("The service is currently unavailable."),
                    &ErrorReason::Listed("backendError"),
                );
            }
        }
        if let Err(refusal) = self.admit(Service::BigQuery, bearer(request.headers()).as_deref()) {
            return self.rest_refusal(Service::BigQuery, &refusal);
        }
        match self.rest.relay_lookup(path).await {
            Ok(answer) => answer,
            Err(error) => {
                self.violation(format!("the local BigQuery service failed: {error:?}"));
                empty(StatusCode::BAD_GATEWAY)
            }
        }
    }
}

/// The start of every token the stand-ins issue, as of Google's own.
pub(super) const SECRET_PREFIX: &str = "ya29.";
/// The start of the mark in the text of every refusal.
pub(super) const ANSWER_MARK: &str = "stand-in-answer-text-";

/// Where a connection entered.
#[derive(Clone, Debug)]
pub(super) enum Entry {
    /// The metadata address of the machine of this name.
    Machine(String),
    /// The one address of the HTTPS services.
    Https,
}

/// The service a request names.
fn requested_service<T>(request: &Request<T>) -> Option<Service> {
    let host = match request.uri().authority() {
        Some(authority) => authority.as_str(),
        None => request.headers().get(HOST)?.to_str().ok()?,
    };
    Service::named(host)
}

/// The bearer token of a request.
pub(super) fn bearer(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    Some(value.strip_prefix("Bearer ")?.to_owned())
}

fn empty(status: StatusCode) -> Response<Body> {
    answer(status, "text/plain", Bytes::new())
}

fn text(status: StatusCode, text: String) -> Response<Body> {
    answer(status, "text/plain", Bytes::from(text))
}

fn answer(status: StatusCode, content_type: &'static str, body: Bytes) -> Response<Body> {
    let mut response = Response::new(Body::new(Full::new(body)));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

/// A success with `body`, of which a truncating fault sends only the first half.
fn success(body: &Value, fault: Option<Fault>) -> Response<Body> {
    let mut bytes = body.to_string().into_bytes();
    if fault == Some(Fault::Truncated) {
        bytes.truncate(bytes.len() / 2);
    }
    answer(StatusCode::OK, "application/json", Bytes::from(bytes))
}

/// Where a REST service of Google's says why it refuses a request.
enum ErrorReason {
    /// Nowhere, because its status says enough.
    Unstated,
    /// In the list of errors BigQuery sends.
    Listed(&'static str),
    /// In the details every newer service sends, such as the IAM Credentials API.
    Detailed(&'static str),
}

/// The error body every REST service of Google's sends.
fn google_error(
    status: StatusCode,
    code: &str,
    message: &str,
    reason: &ErrorReason,
) -> Response<Body> {
    let mut error = json!({
        "code": status.as_u16(),
        "message": message,
        "status": code,
    });
    match reason {
        ErrorReason::Unstated => {}
        ErrorReason::Listed(reason) => {
            error["errors"] = json!([{ "message": message, "domain": "global", "reason": reason }]);
        }
        ErrorReason::Detailed(reason) => {
            error["details"] = json!([{
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                "reason": reason,
                "domain": "googleapis.com",
            }]);
        }
    }
    let body = json!({ "error": error });
    answer(status, "application/json", Bytes::from(body.to_string()))
}

fn asking_to_wait(mut response: Response<Body>, retry_after: Duration) -> Response<Body> {
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from(retry_after.as_secs()));
    response
}

impl RestClient {
    /// Ask the local service for the table at `path`, under its own token.
    async fn relay_lookup(&self, path: &str) -> reqwest::Result<Response<Body>> {
        let mut url = self.origin.clone();
        url.set_path(path);
        let reply = self.client.get(url).bearer_auth(TOKEN).send().await?;
        let status = reply.status();
        let body = reply.bytes().await?;
        Ok(answer(status, "application/json", body))
    }
}
