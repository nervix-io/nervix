//! Bounded HTTPS transport of typed signed licensing requests.
//!
//! Layer: control plane.
//! - **Owns.** Node-resolved requests, challenge refresh, exact retries and typed service refusals.
//! - **Depends on.** Maintained HTTP/TLS clients, the signing capability and protocol encoders.
//! - **Must not know.** Private key bytes, policy grants or graph execution.

mod retained;
use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{BodyChunk, BoundedBody};
use nervix_consensus::{
    ClusterLicensingState, LeadershipObservation, LicensingEnvironment, LicensingMode,
};
use nervix_execution::MemoryClass;
use nervix_licensing_protocol::{
    documents::DecisionResponse,
    problems::{ProblemDetails, ProblemKind},
    requests::{
        ChallengeRequest, ChallengeResponse, ClientDescription, ClientProduct, CommittedState,
        RefreshState, Request, RequestCommon, Secret, StreamTicket, TrustHeld,
    },
};
use nervix_models::Timestamp;
use nervix_primitives::time::{sleep, timeout};
pub(super) use retained::{release, rotation};
use serde::de::DeserializeOwned;
use thiserror::Error;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{basis::OperationBasis, clock};
use crate::application::session_service::SessionServiceImpl;

#[derive(Debug, Error)]
pub(super) enum LicensingRequestError {
    #[error("licensing HTTP client could not be configured")]
    Client,
    #[error("licensing service request failed")]
    Transport,
    #[error("licensing response exceeds its admitted body capacity")]
    Bounds,
    #[error("licensing response does not match the protocol")]
    Response,
    #[error("licensing request exceeded its deadline")]
    Timeout,
    #[error("licensing service refused the request: {code}", code = .kind.code().as_str())]
    Refused { kind: ProblemKind },
    #[error("licensing request signing failed")]
    Signing,
    #[error("licensing work could not acquire its execution reservation")]
    Admission,
    #[error("licensing request could not be committed before submission")]
    Consensus,
    #[error("the license key does not have the declared public identifier and secret format")]
    LicenseKey,
    #[error("licensing request ended with its leadership tenure")]
    Leadership { observed: LeadershipObservation },
    #[error("licensing request ended during node shutdown")]
    Shutdown,
    #[error("the pending release yielded to a foreground licensing command")]
    Foreground,
    #[error("the cluster no longer holds the activation this refresh was for")]
    Superseded,
    #[error("licensing event stream has an invalid content type")]
    ContentType,
}

pub(super) enum Operation {
    Create {
        kind: nervix_models::ActivationKind,
        license_key: Secret,
    },
    Refresh {
        activation_id: Uuid,
        state: RefreshState,
    },
    RotateKey {
        activation_id: Uuid,
        state: CommittedState,
        rotation: nervix_consensus::ClusterKeyRotation,
    },
    Release {
        activation_id: Uuid,
        state: CommittedState,
        identity: nervix_consensus::ClusterIdentity,
        grants_until: Timestamp,
        prepared: Option<nervix_consensus::PreparedLicensingRequest>,
    },
}

pub(super) struct LicensingClient<'a> {
    service: &'a SessionServiceImpl,
    pub(super) environment: LicensingEnvironment,
    client: reqwest::Client,
    budget: Duration,
    backoff_max: Duration,
}

struct SignedRequest {
    body: Zeroizing<String>,
    expires_at: Timestamp,
}

impl Operation {
    fn name(&self) -> nervix_licensing_protocol::requests::Operation {
        match self {
            Self::Create { .. } => nervix_licensing_protocol::requests::Operation::Create,
            Self::Refresh { .. } => nervix_licensing_protocol::requests::Operation::Refresh,
            Self::RotateKey { .. } => nervix_licensing_protocol::requests::Operation::RotateKey,
            Self::Release { .. } => nervix_licensing_protocol::requests::Operation::Release,
        }
    }
}

impl<'a> LicensingClient<'a> {
    pub(super) async fn new(
        service: &'a SessionServiceImpl,
    ) -> Result<Self, Report<LicensingRequestError>> {
        let executor = service.inner.runtime.executor();
        let environment = service.inner.licensing_test_support.environment();
        let dns = service
            .inner
            .runtime
            .dns()
            .ok_or_else(|| Report::new(LicensingRequestError::Client))?
            .clone();
        let entries = service.inner.licensing_test_support.tls_entries();
        let policy = service.inner.runtime.outward_tls().clone();
        let reservation = executor
            .reserve(
                MemoryClass::Management,
                executor.limits().management_event_bytes.as_u64(),
            )
            .await
            .change_context(LicensingRequestError::Admission)?;
        let client = executor
            .run_blocking(
                reservation,
                move |_reservation,
                      cancellation|
                      -> Result<reqwest::Client, Report<LicensingRequestError>> {
                    cancellation
                        .check()
                        .change_context(LicensingRequestError::Client)?;
                    let schema = nervix_models::defined_names(nervix_models::ConnectorKind::Http)
                        .client_schema(nervix_models::ConnectorKind::Http)
                        .assured("HTTP declares a client schema");
                    let reader = nervix_connector::ClientConfigReader::new(
                        nervix_models::ConnectorKind::Http,
                        schema,
                        &entries,
                    );
                    let client =
                        nervix_connector::HttpClientConfig::new(reader, "licensing", &dns, &policy)
                            .build()
                            .change_context(LicensingRequestError::Client)?;
                    cancellation
                        .check()
                        .change_context(LicensingRequestError::Client)?;
                    Ok(client)
                },
            )
            .await
            .change_context(LicensingRequestError::Client)??;
        let parameters = service.cluster_parameters();
        Ok(Self {
            service,
            environment,
            client,
            budget: parameters.licensing_request_timeout(),
            backoff_max: parameters.licensing_retry_backoff_max(),
        })
    }

    async fn body<T: DeserializeOwned>(
        &self,
        response: reqwest::Response,
    ) -> Result<T, Report<LicensingRequestError>> {
        let bytes = Self::read_body(response, self.environment.document_bytes()).await?;
        serde_json::from_slice(&bytes).change_context(LicensingRequestError::Response)
    }

    async fn read_body(
        mut response: reqwest::Response,
        bound: u64,
    ) -> Result<Vec<u8>, Report<LicensingRequestError>> {
        let mut body = BoundedBody::empty(bound, None);
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            Report::new(error.without_url()).change_context(LicensingRequestError::Transport)
        })? {
            nervix_primitives::task::consume_budget().await;
            if let BodyChunk::PastBound = body.take(&chunk) {
                return Err(Report::new(LicensingRequestError::Bounds));
            }
        }
        Ok(body.into_read().bytes)
    }

    async fn challenge(
        &self,
        cluster: &ClusterLicensingState,
    ) -> Result<ChallengeResponse, Report<LicensingRequestError>> {
        let request = self
            .client
            .post(
                self.environment
                    .service()
                    .join("/v1/challenges")
                    .assured("absolute protocol path"),
            )
            .json(&ChallengeRequest {
                cluster_uid: cluster.identity.cluster_uid,
            });
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.budget, async {
                let response = request.send().await.map_err(|error| {
                    Report::new(error.without_url())
                        .change_context(LicensingRequestError::Transport)
                })?;
                if !response.status().is_success() {
                    let problem: ProblemDetails = self.body(response).await?;
                    return Err(Report::new(LicensingRequestError::Refused {
                        kind: problem.kind,
                    }));
                }
                self.body(response).await
            })
        )
        .await
        .change_context(LicensingRequestError::Timeout)?
    }

    /// Asks the licensing service for `operation`, which was decided from `basis`, and ends with the
    /// tenure the basis was read in.
    pub(super) async fn perform(
        &self,
        basis: &OperationBasis,
        operation: Operation,
        request_id: Uuid,
    ) -> Result<DecisionResponse, Report<LicensingRequestError>> {
        let consensus = &self.service.inner.consensus;
        let mut topology = consensus.observer().subscribe_topology();
        if let Some(observed) = consensus.observed_end_of(&basis.tenure) {
            return Err(Report::new(LicensingRequestError::Leadership { observed }));
        }
        let yields_to_foreground = matches!(operation, Operation::Release { .. });
        // An adoption refresh asks about an activation the cluster does not hold yet.
        let refreshed = match &operation {
            Operation::Refresh {
                activation_id,
                state: RefreshState::Committed(_),
            } => Some(*activation_id),
            Operation::Refresh {
                state: RefreshState::Adoption,
                ..
            }
            | Operation::Create { .. }
            | Operation::RotateKey { .. }
            | Operation::Release { .. } => None,
        };
        // An operator's release commits without the request turn, so a refresh of the committed
        // activation can outlive it; it then ends at once instead of asking the service about a
        // released one.
        let mut superseded = std::pin::pin!(async {
            match refreshed {
                Some(activation_id) => self.activation_ended(activation_id).await,
                None => std::future::pending::<()>().await,
            }
        });
        let mut work = std::pin::pin!(self.perform_request(&basis.state, operation, request_id));
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                result = &mut work => return result,
                _ = self.service.inner.drain_support_shutdown.cancelled() => return Err(Report::new(LicensingRequestError::Shutdown)),
                _ = self.service.inner.licensing_requests.foreground_requested(), if yields_to_foreground => return Err(Report::new(LicensingRequestError::Foreground)),
                () = &mut superseded => return Err(Report::new(LicensingRequestError::Superseded)),
                changed = topology.changed() => {
                    if let Some(observed) = consensus.observed_end_of(&basis.tenure) {
                        return Err(Report::new(LicensingRequestError::Leadership { observed }));
                    }
                    if !changed {
                        let observed = LeadershipObservation::NoLeader;
                        return Err(Report::new(LicensingRequestError::Leadership { observed }));
                    }
                },
            }
        }
    }

    /// Completes once the committed licensing state no longer holds `activation_id` as the
    /// cluster's activation.
    async fn activation_ended(&self, activation_id: Uuid) {
        let observer = self.service.inner.consensus.observer();
        // Subscribing before the first read leaves no commit between a read and the next wait
        // unseen.
        let mut applied = observer.subscribe_applied();
        loop {
            nervix_primitives::task::consume_budget().await;
            let committed = observer.licensing_snapshot();
            if !super::notifications::holds_activation(
                committed.initialized.as_ref(),
                activation_id,
            ) {
                return;
            }
            if applied.changed().await.is_err() {
                // The state machine stopped with its node; shutdown or leadership ends the request.
                std::future::pending::<()>().await;
            }
        }
    }

    async fn perform_request(
        &self,
        cluster: &ClusterLicensingState,
        operation: Operation,
        request_id: Uuid,
    ) -> Result<DecisionResponse, Report<LicensingRequestError>> {
        let mut signed = operation.prepared().map(|request| SignedRequest {
            body: Zeroizing::new(request.body().to_owned()),
            expires_at: request.expires_at,
        });
        let mut backoff = self.budget.min(self.backoff_max);
        loop {
            nervix_primitives::task::consume_budget().await;
            let now = clock::observe(self.service.inner.runtime.fault_injection());
            let attempt = async {
                if signed.is_none()
                    || (!operation.retains_request()
                        && !matches!(signed.as_ref(), Some(request) if now < request.expires_at))
                {
                    let challenge = self.challenge(cluster).await?;
                    let expires_at = Timestamp::try_from(challenge.expires_at)
                        .change_context(LicensingRequestError::Response)?;
                    let request = self
                        .request(cluster, &operation, request_id, challenge, now)
                        .await?;
                    // Finding the signer takes and returns a management charge of its own, so it
                    // comes first: nothing waits for room while holding part of the class.
                    let signer = operation.signer(self, request_id).await?;
                    let executor = self.service.inner.runtime.executor();
                    let reservation = executor
                        .reserve(MemoryClass::Management, self.environment.document_bytes())
                        .await
                        .change_context(LicensingRequestError::Admission)?;
                    let prepared = SignedRequest {
                        body: Zeroizing::new(
                            signer
                                .sign(request, self.environment.limits(), reservation)
                                .await
                                .change_context(LicensingRequestError::Signing)?,
                        ),
                        expires_at,
                    };
                    operation.retain(self, request_id, &prepared).await?;
                    signed = Some(prepared);
                }
                let route = match &operation {
                    Operation::Create { .. } => "/v1/activations".to_owned(),
                    Operation::Refresh { activation_id, .. } => {
                        format!("/v1/activations/{activation_id}/refresh")
                    }
                    Operation::RotateKey { activation_id, .. } => {
                        format!("/v1/activations/{activation_id}/key")
                    }
                    Operation::Release { activation_id, .. } => {
                        format!("/v1/activations/{activation_id}/release")
                    }
                };
                nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    timeout(self.budget, async {
                        let response = self
                            .client
                            .post(
                                self.environment
                                    .service()
                                    .join(&route)
                                    .assured("absolute protocol path"),
                            )
                            .header(reqwest::header::CONTENT_TYPE, "application/jose")
                            .body(
                                signed
                                    .as_ref()
                                    .verified("request was signed")
                                    .body
                                    .as_bytes()
                                    .to_vec(),
                            )
                            .send()
                            .await
                            .map_err(|error| {
                                Report::new(error.without_url())
                                    .change_context(LicensingRequestError::Transport)
                            })?;
                        if !response.status().is_success() {
                            let problem: ProblemDetails = self.body(response).await?;
                            return Err(Report::new(LicensingRequestError::Refused {
                                kind: problem.kind,
                            }));
                        }
                        self.body(response).await
                    })
                )
                .await
                .change_context(LicensingRequestError::Timeout)?
            }
            .await;
            match attempt {
                Ok(response) => return Ok(response),
                Err(error) => {
                    let (mut retry, outcome) = failed_attempt(error.current_context());
                    if matches!(
                        error.current_context(),
                        LicensingRequestError::Refused {
                            kind: ProblemKind::ChallengeInvalid
                        }
                    ) {
                        signed = None;
                        retry = true;
                    }
                    if let Some(outcome) = outcome {
                        self.service.inner.licensing.record_request(
                            operation.name(),
                            outcome,
                            clock::observe(self.service.inner.runtime.fault_injection()),
                        );
                    }
                    tracing::warn!(error = %format_args!("{error:#}"), retry, "licensing request failed");
                    if !retry {
                        return Err(error);
                    }
                    let nanos = u64::try_from(backoff.as_nanos())
                        .assured("validated u32-seconds backoff fits u64 nanoseconds");
                    let jitter = Duration::from_nanos(nervix_crypto::random::u64() % nanos);
                    nervix_primitives::select! {
                        _ = nervix_primitives::declare_timer!(retry, "Request retry backoff toward the licensing service", setting = "LICENSING_REQUEST_TIMEOUT, LICENSING_RETRY_BACKOFF_MAX" => sleep(jitter)) => {},
                        _ = self.service.inner.licensing_requests.refresh_requested(), if matches!(&operation, Operation::Refresh { .. }) => {},
                    }
                    let doubled = nervix_primitives::expect_lint!(
                        nervix::hidden_tunable,
                        "the licensing request backoff keeps doubling until its repair task \
                         decides how it grows https://app.clickup.com/t/86bd8j4cq",
                        backoff.checked_mul(2)
                    );
                    backoff = doubled
                        .assured("doubling a validated u32-seconds backoff fits Duration")
                        .min(self.backoff_max);
                }
            }
        }
    }

    fn common(
        &self,
        cluster: &ClusterLicensingState,
        identity: &nervix_consensus::ClusterIdentity,
        request_id: Uuid,
        challenge: ChallengeResponse,
        now: Timestamp,
    ) -> RequestCommon {
        RequestCommon {
            protocol: 1,
            request_id,
            challenge: challenge.challenge,
            sent_at: now.into_datetime(),
            aud: self.environment.service().clone(),
            cluster_uid: identity.cluster_uid,
            display_name: identity.cluster_uid.to_string(),
            client: ClientDescription {
                product: ClientProduct::NervixServer,
                version: env!("CARGO_PKG_VERSION").to_owned(),
            },
            key_generation: identity.key_generation.get(),
            trust_held: held(cluster),
        }
    }

    async fn request(
        &self,
        cluster: &ClusterLicensingState,
        operation: &Operation,
        request_id: Uuid,
        challenge: ChallengeResponse,
        now: Timestamp,
    ) -> Result<Request, Report<LicensingRequestError>> {
        let common = self.common(
            cluster,
            operation.identity(cluster),
            request_id,
            challenge,
            now,
        );
        match operation {
            Operation::Create { kind, license_key } => Ok(Request::Create {
                common,
                kind: *kind,
                license_key: license_key.clone(),
                cluster_key: cluster.identity.public_jwk.clone(),
            }),
            Operation::Refresh {
                activation_id,
                state,
            } => Ok(Request::Refresh {
                common,
                activation_id: *activation_id,
                state: state.clone(),
                transitions: match &cluster.record.mode {
                    LicensingMode::Activated(activation) => activation.transitions.reported(),
                    _ => Vec::new(),
                },
            }),
            Operation::Release {
                activation_id,
                state,
                grants_until,
                ..
            } => Ok(Request::Release {
                common,
                activation_id: *activation_id,
                state: state.clone(),
                grants_until: grants_until.into_datetime(),
                reason: "operator_release".to_owned(),
            }),
            Operation::RotateKey {
                activation_id,
                state,
                rotation,
            } => {
                let proof = operation.rotation_proof(self, &common).await?;
                Ok(Request::RotateKey {
                    common,
                    activation_id: *activation_id,
                    state: state.clone(),
                    new_key: rotation.next_identity.public_jwk.clone(),
                    proof,
                })
            }
        }
    }

    /// One fresh, single-use ticket per connection; the stream owner fences its tenure.
    pub(super) async fn subscribe(
        &self,
        cluster: &ClusterLicensingState,
        last_event: Option<u64>,
    ) -> Result<reqwest::Response, Report<LicensingRequestError>> {
        let LicensingMode::Activated(activation) = &cluster.record.mode else {
            return Err(Report::new(LicensingRequestError::Superseded));
        };
        // The signer and the ticket's charge are the node's own to wait for, so the waits stay
        // outside the licensing service's budget. Finding the signer takes and returns a
        // management charge of its own, so it comes before the ticket's: nothing waits for room
        // while holding part of the class.
        let signer = self
            .service
            .inner
            .consensus
            .cluster_signer()
            .await
            .change_context(LicensingRequestError::Signing)?
            .verified("an activated cluster has its signing identity");
        let executor = self.service.inner.runtime.executor();
        let reservation = executor
            .reserve(MemoryClass::Management, self.environment.document_bytes())
            .await
            .change_context(LicensingRequestError::Admission)?;
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.budget, async {
                let challenge = self.challenge(cluster).await?;
                let now = clock::observe(self.service.inner.runtime.fault_injection());
                let request_id = clock::request_id(self.service.inner.runtime.fault_injection());
                let ticket = StreamTicket {
                    common: self.common(cluster, &cluster.identity, request_id, challenge, now),
                    activation_id: activation.binding.activation_id,
                    state: CommittedState {
                        applied_decision_revision: activation.decision.revision,
                        applied_conditions_revision: activation.decision.conditions_revision,
                        licensing_time: cluster.record.licensing_time.into_datetime(),
                    },
                };
                let ticket = Zeroizing::new(
                    signer
                        .sign(ticket, self.environment.limits(), reservation)
                        .await
                        .change_context(LicensingRequestError::Signing)?,
                );
                let route = format!(
                    "/v1/activations/{}/events",
                    activation.binding.activation_id
                );
                let mut request = self
                    .client
                    .get(
                        self.environment
                            .service()
                            .join(&route)
                            .assured("the typed activation forms an absolute protocol path"),
                    )
                    .header(reqwest::header::ACCEPT, "text/event-stream")
                    .bearer_auth(&*ticket);
                if let Some(revision) = last_event {
                    request = request.header("last-event-id", revision.to_string());
                }
                let response = request.send().await.map_err(|error| {
                    Report::new(error.without_url())
                        .change_context(LicensingRequestError::Transport)
                })?;
                if !response.status().is_success() {
                    let problem: ProblemDetails = self.body(response).await?;
                    return Err(Report::new(LicensingRequestError::Refused {
                        kind: problem.kind,
                    }));
                }
                let Some(content_type) = response.headers().get(reqwest::header::CONTENT_TYPE)
                else {
                    return Err(Report::new(LicensingRequestError::ContentType));
                };
                let content_type = content_type
                    .to_str()
                    .change_context(LicensingRequestError::ContentType)?;
                let content_type = content_type
                    .parse::<mime::Mime>()
                    .change_context(LicensingRequestError::ContentType)?;
                if content_type.essence_str() != "text/event-stream" {
                    return Err(Report::new(LicensingRequestError::ContentType));
                }
                Ok(response)
            })
        )
        .await
        .change_context(LicensingRequestError::Timeout)?
    }
}

fn held(cluster: &ClusterLicensingState) -> TrustHeld {
    let mut held = TrustHeld {
        working_keys: Vec::new(),
        revocation_serials: Vec::new(),
        succession_serials: Vec::new(),
    };
    for document in &cluster.record.trust {
        match document.typ {
            nervix_licensing_protocol::document::DocumentType::WorkingKey => {
                held.working_keys.extend(document.kid.clone())
            }
            nervix_licensing_protocol::document::DocumentType::Revocation => {
                held.revocation_serials.push(document.serial)
            }
            nervix_licensing_protocol::document::DocumentType::Succession => {
                held.succession_serials.push(document.serial)
            }
            _ => unreachable!("stored trust identities validate before publication"),
        }
    }
    held
}

fn failed_attempt(error: &LicensingRequestError) -> (bool, Option<crate::licensing::RequestEvent>) {
    use crate::licensing::RequestEvent;
    match error {
        LicensingRequestError::Transport => (true, Some(RequestEvent::Unreachable)),
        LicensingRequestError::Timeout => (true, Some(RequestEvent::Timeout)),
        LicensingRequestError::Refused { kind } => (
            kind.code().retryable(),
            Some(RequestEvent::RefusedByService(kind.code())),
        ),
        LicensingRequestError::Response
        | LicensingRequestError::Bounds
        | LicensingRequestError::ContentType => (false, Some(RequestEvent::RejectedByCluster)),
        LicensingRequestError::Admission
        | LicensingRequestError::Signing
        | LicensingRequestError::Consensus => (true, None),
        LicensingRequestError::Client
        | LicensingRequestError::LicenseKey
        | LicensingRequestError::Leadership { .. }
        | LicensingRequestError::Shutdown => (false, None),
        LicensingRequestError::Foreground | LicensingRequestError::Superseded => (false, None),
    }
}

pub(super) fn refresh(cluster: &ClusterLicensingState) -> Option<Operation> {
    let LicensingMode::Activated(activation) = &cluster.record.mode else {
        return None;
    };
    Some(Operation::Refresh {
        activation_id: activation.binding.activation_id,
        state: RefreshState::Committed(CommittedState {
            applied_decision_revision: activation.decision.revision,
            applied_conditions_revision: activation.decision.conditions_revision,
            licensing_time: cluster.record.licensing_time.into_datetime(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use bytes::Bytes;
    use futures_util::stream;
    use http_body_util::StreamBody;
    use hyper::body::Frame;

    use super::*;

    fn response_with_chunks(chunks: [&'static [u8]; 2]) -> reqwest::Response {
        let frames =
            chunks.map(|chunk| Ok::<_, Infallible>(Frame::data(Bytes::from_static(chunk))));
        let stream = StreamBody::new(stream::iter(frames));
        reqwest::Response::from(http::Response::new(reqwest::Body::wrap(stream)))
    }

    #[nervix_primitives::test]
    async fn licensing_response_buffer_capacity_stays_within_the_envelope_bound() {
        let response = response_with_chunks([b"0123456789abcdef", b"g"]);
        let bytes = LicensingClient::read_body(response, 17)
            .await
            .expect("an answer at the limit must be accepted");

        assert_eq!(bytes, b"0123456789abcdefg");
        let capacity = bytes.capacity();
        assert!(
            capacity <= 17,
            "response buffer capacity {capacity} exceeds the 17-byte limit"
        );
    }

    #[nervix_primitives::test]
    async fn licensing_response_one_byte_past_the_envelope_bound_is_rejected() {
        let response = response_with_chunks([b"0123456789abcdef", b"gh"]);
        let error = LicensingClient::read_body(response, 17)
            .await
            .expect_err("an answer over the limit must be rejected");

        assert!(matches!(
            error.current_context(),
            LicensingRequestError::Bounds
        ));
    }

    #[test]
    fn local_admission_refusal_is_retryable_without_claiming_a_service_outage() {
        for error in [
            LicensingRequestError::Admission,
            LicensingRequestError::Signing,
        ] {
            let (retry, observation) = failed_attempt(&error);
            assert!(
                retry,
                "local work that judged nothing must remain retryable"
            );
            assert!(
                observation.is_none(),
                "local failure cannot change service connectivity or its HTTP counters"
            );
        }
    }
}
