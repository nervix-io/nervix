//! Who a request belongs to, and whether it may act.
//!
//! Layer: control plane.
//!
//! - **Owns.** Basic credentials on every transport, the password hash, the user record, and the
//!   rate limit an unauthenticated caller is held to.
//! - **Depends on.** Consensus, the bounded executor and the cryptography boundary.
//! - **Must not know.** What an authenticated caller goes on to do.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{fmt, num::NonZeroU32};

use base64::{Engine, engine::general_purpose::STANDARD as BASE64_STANDARD};
use error_stack::{Report, ResultExt as _};
use http_body_util::Full;
use hyper::{
    Request as HyperRequest, Response as HyperResponse, StatusCode,
    body::{Bytes, Incoming as HyperIncoming},
    header::{AUTHORIZATION, WWW_AUTHENTICATE},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{UserAuthentication, UserRecord};
use nervix_crypto::password::{Iterations, Password, Salt};
use nervix_execution::{AdmissionError, CpuSemaphore, ExecutionError, Executor, MemoryClass};
#[cfg(all(test, feature = "testing"))]
use nervix_models::{CreateStatement, CreateUser};
use nervix_models::{PasswordCost, PasswordCredential, UserName, UserPassword};
use thiserror::Error;
use tonic::{Status, metadata::MetadataMap};
use tracing::{debug, warn};

#[cfg(all(test, feature = "testing"))]
use super::{
    command_result::CommandResult,
    model_mutation::{command_error, command_ok, command_ok_already_existed},
};
use super::{
    session_service::SessionServiceImpl,
    web_console::{WEB_CONSOLE_AUTH_QUERY_PARAM, web_console_query_param},
};

pub(in crate::application) const DEFAULT_USER: &str = "default";

const BASIC_AUTH_REALM: &str = "Nervix";

mod pacing;

pub(in crate::application) use pacing::AuthenticationPacing;

/// The credentials a `Basic` authorization token carries, or `None` when it carries none.
///
/// A token that is not base64, not UTF-8, or not `user:password` is a malformed header rather than
/// a wrong password, and the caller answers both the same way. Nothing about the token is reported,
/// because it is the secret.
fn credentials_from_basic_token(token: &str) -> Option<BasicAuthCredentials> {
    let decoded = BASE64_STANDARD.decode(token).ok()?;
    let decoded = String::from_utf8(decoded).ok()?;
    let (username, password) = decoded.split_once(':')?;
    if username.is_empty() {
        return None;
    }
    Some(BasicAuthCredentials {
        username: username.to_string(),
        password: password.to_string(),
    })
}

fn credentials_from_basic_authorization(value: &str) -> Option<BasicAuthCredentials> {
    let (scheme, token) = value.trim().split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("Basic") {
        return None;
    }
    credentials_from_basic_token(token.trim())
}

pub(in crate::application) fn credentials_from_metadata(
    metadata: &MetadataMap,
) -> Option<BasicAuthCredentials> {
    let value = metadata.get("authorization")?;
    let Ok(value) = value.to_str() else {
        return None;
    };
    credentials_from_basic_authorization(value)
}

pub(in crate::application) fn credentials_from_web_console_request(
    request: &HyperRequest<HyperIncoming>,
) -> Option<BasicAuthCredentials> {
    if let Some(value) = request.headers().get(AUTHORIZATION)
        && let Ok(value) = value.to_str()
        && let Some(credentials) = credentials_from_basic_authorization(value)
    {
        return Some(credentials);
    }
    let token = web_console_query_param(request.uri().query(), WEB_CONSOLE_AUTH_QUERY_PARAM)?;
    credentials_from_basic_token(&token)
}

pub(in crate::application) fn unauthorized_basic_response() -> HyperResponse<Full<Bytes>> {
    HyperResponse::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header(
            WWW_AUTHENTICATE,
            format!("Basic realm=\"{BASIC_AUTH_REALM}\""),
        )
        .body(Full::new(Bytes::from_static(b"authentication failed")))
        .assured(
            "the status and header values are typed constants or generated ASCII, which the http \
             builder always accepts",
        )
}

/// The answer to credentials the node could not verify now: they were not judged, so the caller
/// may present them again once the node has room.
pub(in crate::application) fn busy_authentication_response() -> HyperResponse<Full<Bytes>> {
    HyperResponse::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .body(Full::new(Bytes::from_static(
            b"the node could not verify credentials now; retry",
        )))
        .assured("the status is a typed constant, which the http builder always accepts")
}

#[derive(Clone, PartialEq, Eq)]
pub(in crate::application) struct BasicAuthCredentials {
    pub(in crate::application) username: String,
    pub(in crate::application) password: String,
}

impl Drop for BasicAuthCredentials {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.password);
    }
}

impl fmt::Debug for BasicAuthCredentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BasicAuthCredentials")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Error)]
pub(in crate::application) enum GrpcAuthenticationError {
    #[error("authentication required")]
    Required,
    #[error("authentication failed")]
    Failed,
    #[error("the node could not verify credentials now; retry")]
    Busy,
}

/// Why a call did not authenticate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "credential checks expose one deliberate rejection for invalid user names, \
                  unknown users and wrong passwords; verification failures have their own \
                  operator diagnostic and never reveal credential details to the caller"
    )
)]
pub(in crate::application) enum AuthenticationRefusal {
    /// The call presented no readable Basic credentials.
    Missing,
    /// The user is unknown, the name is invalid, or the password is wrong.
    Rejected,
    /// The node's bounded execution could not take the verification now, so the credentials were
    /// not judged at all.
    Unavailable,
}

impl From<AuthenticationRefusal> for GrpcAuthenticationError {
    fn from(refusal: AuthenticationRefusal) -> Self {
        match refusal {
            AuthenticationRefusal::Missing => Self::Required,
            AuthenticationRefusal::Rejected => Self::Failed,
            AuthenticationRefusal::Unavailable => Self::Busy,
        }
    }
}

#[derive(Debug, Error)]
pub(in crate::application) enum PasswordHashError {
    #[error("the node's bounded execution could not take the password hash now")]
    Busy,
    #[error("the password hash needs more working memory than the node's credentials budget holds")]
    ExceedsBudget,
    #[error("the caller stopped waiting for the password hash before it started")]
    Cancelled,
    #[error("the FIPS module did not approve the password calculation")]
    NotApproved,
}

/// The boundary's iteration count for a validated cost: both share the module's 1,000-iteration
/// floor, which a unit test holds equal.
fn iterations(cost: PasswordCost) -> Iterations {
    Iterations::new(cost.get().get())
        .assured("a password cost is never below the module's iteration floor")
}

// The password profile sits inside the module's password bounds. A code point takes at least one
// byte, so the profile's minimum count of characters is at least as many bytes.
const _: () = assert!(UserPassword::MINIMUM_CHARACTERS >= Password::MINIMUM_BYTES);
const _: () = assert!(UserPassword::MAXIMUM_BYTES <= Password::MAXIMUM_BYTES);

/// The boundary's password for one inside the password profile, whose bounds sit inside the
/// module's, as the assertions above hold at compile time.
fn module_password(password: &UserPassword) -> Password<'_> {
    Password::new(password.as_bytes())
        .assured("the password profile sits inside the module's password bounds")
}

impl PasswordHashError {
    /// A charge the credentials budget could not grant: waiting for room is the budget's own
    /// backpressure,
    /// so only a hash larger than the whole budget or a closed budget reaches here.
    fn from_admission(error: Report<AdmissionError>) -> Report<Self> {
        let failure = match error.current_context() {
            AdmissionError::ExceedsBudget { .. } | AdmissionError::DifferentBudget { .. } => {
                Self::ExceedsBudget
            }
            AdmissionError::BudgetExhausted { .. } | AdmissionError::BudgetClosed { .. } => {
                Self::Busy
            }
        };
        error.change_context(failure)
    }

    fn from_execution(error: Report<ExecutionError>) -> Report<Self> {
        let failure = match error.current_context() {
            ExecutionError::PoolClosed { .. } => Self::Busy,
        };
        error.change_context(failure)
    }
}

impl GrpcAuthenticationError {
    /// The status a call whose credentials did not authenticate it ends with. It names the
    /// refusal and nothing beneath it.
    pub(in crate::application) fn status(report: Report<Self>) -> Status {
        let refusal = report.current_context();
        match refusal {
            Self::Required | Self::Failed => Status::unauthenticated(refusal.to_string()),
            Self::Busy => Status::unavailable(refusal.to_string()),
        }
    }
}

/// Derive a credential behind the password semaphore, under the fixed workspace charge.
pub(in crate::application) async fn hash_password(
    executor: &Executor,
    password: UserPassword,
    cost: PasswordCost,
) -> error_stack::Result<PasswordCredential, PasswordHashError> {
    let reservation = executor
        .reserve(
            MemoryClass::Credentials,
            executor.limits().credential_working_bytes.as_u64(),
        )
        .await
        .map_err(PasswordHashError::from_admission)?;
    let hashed = executor
        .run_behind(
            CpuSemaphore::Password,
            reservation,
            move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(PasswordHashError::Cancelled)?;
                let salt = nervix_crypto::random::bytes::<16>();
                let digest = nervix_crypto::password::derive(
                    iterations(cost),
                    Salt::from(&salt),
                    module_password(&password),
                )
                .change_context(PasswordHashError::NotApproved)?;
                Ok(PasswordCredential::Pbkdf2HmacSha512 { cost, salt, digest })
            },
        )
        .await;
    match hashed {
        Ok(value) => value,
        Err(error) => Err(PasswordHashError::from_execution(error)),
    }
}

/// Random salts for this node's dummy verification and padding. They never enter a credential.
#[derive(Clone, Copy)]
pub(in crate::application) struct AuthenticationSalts {
    missing_user: [u8; 16],
    padding: [u8; 16],
}

impl AuthenticationSalts {
    pub(in crate::application) fn generate() -> Self {
        Self {
            missing_user: nervix_crypto::random::bytes(),
            padding: nervix_crypto::random::bytes(),
        }
    }
}

/// Replay compares only the admitted credential. Public authentication performs uniform work.
enum PasswordVerification {
    Admitted(PasswordCredential),
    Authentication {
        input: nervix_consensus::AuthenticationInput,
        salts: AuthenticationSalts,
    },
}

/// Every authentication spends the module's minimum count of padding iterations plus the work
/// that verification saved, so the padding calculation is one the module approves.
fn authentication_padding(work: PasswordCost, verification: PasswordCost) -> Iterations {
    let padding = work
        .get()
        .get()
        .checked_sub(verification.get().get())
        .assured("the captured work count covers every credential in its publication")
        .checked_add(Iterations::MINIMUM)
        .assured("the work count's declared bound leaves room for the module's minimum");
    Iterations::new(padding).verified("the module's minimum was added to the padding above")
}

impl PasswordVerification {
    fn verify(
        self,
        password: Password<'_>,
        cancellation: &nervix_execution::Cancellation,
    ) -> error_stack::Result<bool, PasswordHashError> {
        match self {
            Self::Admitted(credential) => nervix_crypto::password::verify(
                iterations(credential.cost()),
                Salt::from(credential.salt()),
                password,
                credential.digest(),
            )
            .change_context(PasswordHashError::NotApproved),
            Self::Authentication { input, salts } => {
                let work = input.work();
                let (matched, cost) = match input.into_credential() {
                    Some(credential) => {
                        let matched = nervix_crypto::password::verify(
                            iterations(credential.cost()),
                            Salt::from(credential.salt()),
                            password,
                            credential.digest(),
                        )
                        .change_context(PasswordHashError::NotApproved)?;
                        (matched, credential.cost())
                    }
                    None => {
                        // No user is fabricated: this is only the same cryptographic workload.
                        std::hint::black_box(
                            nervix_crypto::password::verify(
                                iterations(work),
                                Salt::from(&salts.missing_user),
                                password,
                                &[0; 64],
                            )
                            .change_context(PasswordHashError::NotApproved)?,
                        );
                        (false, work)
                    }
                };
                cancellation
                    .check()
                    .change_context(PasswordHashError::Cancelled)?;
                let padding = authentication_padding(work, cost);
                std::hint::black_box(
                    nervix_crypto::password::derive(padding, Salt::from(&salts.padding), password)
                        .change_context(PasswordHashError::NotApproved)?,
                );
                Ok(matched)
            }
        }
    }
}

async fn verify_password(
    executor: &Executor,
    verification: PasswordVerification,
    password: UserPassword,
) -> error_stack::Result<bool, PasswordHashError> {
    let reservation = executor
        .reserve(
            MemoryClass::Credentials,
            executor.limits().credential_working_bytes.as_u64(),
        )
        .await
        .map_err(PasswordHashError::from_admission)?;
    let verified = executor
        .run_behind(
            CpuSemaphore::Password,
            reservation,
            move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(PasswordHashError::Cancelled)?;
                verification.verify(module_password(&password), cancellation)
            },
        )
        .await;
    match verified {
        Ok(value) => value,
        Err(error) => Err(PasswordHashError::from_execution(error)),
    }
}

pub(in crate::application) async fn verify_password_credential(
    executor: &Executor,
    credential: PasswordCredential,
    password: UserPassword,
) -> error_stack::Result<bool, PasswordHashError> {
    verify_password(
        executor,
        PasswordVerification::Admitted(credential),
        password,
    )
    .await
}

pub(in crate::application) async fn prepare_user_record(
    executor: &Executor,
    name: UserName,
    password: UserPassword,
    labels: nervix_models::EntityLabels,
    cost: PasswordCost,
) -> error_stack::Result<UserRecord, PasswordHashError> {
    let password_credential = hash_password(executor, password, cost).await?;
    Ok(UserRecord {
        name,
        password_credential,
        labels,
        status: nervix_models::UserAccessStatus::Enabled,
    })
}

impl SessionServiceImpl {
    pub(in crate::application) fn password_creation_cost(&self) -> PasswordCost {
        PasswordCost::try_from(self.cluster_parameters().password_iterations())
            .assured("the committed parameter validates its cost")
    }

    pub(in crate::application) fn new_authentication_pacing(
        settings: &nervix_models::ControlPlaneCapabilities,
    ) -> AuthenticationPacing {
        AuthenticationPacing::new(
            NonZeroU32::try_from(settings.authentication_attempts_per_second())
                .assured("the capability's portable count bound fits positive u32 pacing"),
        )
    }

    /// Authenticates the Basic credentials a call presented, or refuses a call that presented none.
    pub(in crate::application) async fn authenticate(
        &self,
        credentials: Option<&BasicAuthCredentials>,
    ) -> Result<UserAuthentication, AuthenticationRefusal> {
        let Some(credentials) = credentials else {
            return Err(AuthenticationRefusal::Missing);
        };
        self.authenticate_basic_credentials(credentials).await
    }

    /// Whether `credentials` name a user and that user's password.
    ///
    /// Every name receives the common bounded verification workload captured with its user
    /// publication. Unknown and invalid names use the same password semaphore and memory charge as
    /// known names; lower-cost credentials receive padding to that captured work count.
    async fn authenticate_basic_credentials(
        &self,
        credentials: &BasicAuthCredentials,
    ) -> Result<UserAuthentication, AuthenticationRefusal> {
        let user_name = UserName::parse(&credentials.username).ok();
        let name = match &user_name {
            Some(name) => name.as_str().to_owned(),
            None => credentials.username.to_ascii_lowercase(),
        };
        let admission = self
            .inner
            .authentication_pacing
            .before_verification(&name)
            .await;
        let outcome = self.verify_basic_credentials(credentials, user_name).await;
        match &outcome {
            Ok(_) => self.inner.authentication_pacing.authenticated(&name).await,
            Err(AuthenticationRefusal::Rejected) => {
                self.inner
                    .authentication_pacing
                    .refused(name, admission)
                    .await;
            }
            Err(AuthenticationRefusal::Missing | AuthenticationRefusal::Unavailable) => {}
        }
        let authenticated = outcome?;
        if authenticated.revocation().is_some() {
            return Err(AuthenticationRefusal::Rejected);
        }
        Ok(authenticated)
    }

    /// Verifies credentials only after their presented name's quota has admitted the attempt.
    async fn verify_basic_credentials(
        &self,
        credentials: &BasicAuthCredentials,
        user_name: Option<UserName>,
    ) -> Result<UserAuthentication, AuthenticationRefusal> {
        // No account holds a password outside the profile, so such a password is wrong for every
        // name. It is refused before any password work: the module approves no calculation over it.
        let password = match UserPassword::try_from(credentials.password.clone()) {
            Ok(password) => password,
            Err(error) => {
                debug!(error = %format_args!("{error:#}"), "the presented password is outside the password profile");
                return Err(AuthenticationRefusal::Rejected);
            }
        };
        let Some(input) = self
            .inner
            .consensus
            .authentication_input(user_name.as_ref())
        else {
            return Err(AuthenticationRefusal::Unavailable);
        };
        let account_id = input.account_id();
        let revision = input.revision();
        let verified = verify_password(
            self.inner.runtime.executor(),
            PasswordVerification::Authentication {
                input,
                salts: self.inner.authentication_salts,
            },
            password,
        )
        .await;
        let matched = match verified {
            Ok(matched) => matched,
            Err(error) => {
                if let PasswordHashError::Busy = error.current_context() {
                    debug!(error = %format_args!("{error:#}"), "credential verification was not admitted");
                } else {
                    warn!(error = %format_args!("{error:#}"), "credential verification failed");
                }
                // Only a completed verifier can judge a password. A worker failure neither
                // paces the user nor clears a pacing it already has.
                return Err(AuthenticationRefusal::Unavailable);
            }
        };
        if matched
            && let (Some(account_id), Some(name), Some(revision)) =
                (account_id, user_name, revision)
            && let Some(authenticated) = self
                .inner
                .consensus
                .authenticate_current_credential(account_id, name, revision)
        {
            return Ok(authenticated);
        }
        Err(AuthenticationRefusal::Rejected)
    }

    #[cfg(all(test, feature = "testing"))]
    pub(in crate::application) async fn create_user(
        &self,
        create: CreateStatement<CreateUser>,
    ) -> CommandResult {
        let if_not_exists = create.if_not_exists;
        let mut create = create.body;
        let password = match UserPassword::try_from(std::mem::take(&mut create.password)) {
            Ok(password) => password,
            Err(error) => {
                return command_error(format!(
                    "failed to create user '{}': {error:#}",
                    create.name.as_str()
                ));
            }
        };
        if self
            .inner
            .consensus
            .current_user(&create.name)
            .await
            .is_some()
        {
            if if_not_exists {
                return match self.wait_for_authoritative_visibility().await {
                    Ok(()) => command_ok_already_existed(format!(
                        "user '{}' already exists",
                        create.name.as_str()
                    )),
                    Err(error) => command_error(format!(
                        "user '{}' exists, but authoritative visibility did not complete: {error}",
                        create.name.as_str()
                    )),
                };
            }
            return command_error(format!("user '{}' already exists", create.name.as_str()));
        }
        let user = match prepare_user_record(
            self.inner.runtime.executor(),
            create.name.clone(),
            password,
            std::mem::take(&mut create.labels),
            self.password_creation_cost(),
        )
        .await
        {
            Ok(user) => user,
            Err(error) => {
                return command_error(format!(
                    "failed to hash password for user '{}': {error}",
                    create.name.as_str()
                ));
            }
        };
        match self.inner.consensus.initialize_user_directory(user).await {
            Ok(()) => match self.wait_for_authoritative_visibility().await {
                Ok(()) => command_ok(format!("created user '{}'", create.name.as_str())),
                Err(error) => command_error(format!(
                    "created user '{}', but authoritative visibility did not complete: {error}",
                    create.name.as_str()
                )),
            },
            Err(error) => {
                self.consensus_report_response(
                    &error,
                    format!("failed to create user '{}'", create.name.as_str()),
                )
                .await
            }
        }
    }
}

#[cfg(all(test, feature = "testing"))]
mod tests {
    use std::time::Duration;

    #[cfg(feature = "testing")]
    use nervix_consensus::{ConsensusTestProbe, StorageBoundary};
    use nervix_execution::{ExecutionConfig, MemoryBudgets, OperationLimits};
    use nervix_models::{CreateStatement, CreateUser, PasswordCost, UserName};
    use nervix_recovery::Discarded as _;
    use ubyte::ByteUnit;

    use super::*;

    fn user_password(password: &str) -> UserPassword {
        UserPassword::try_from(password.to_string())
            .assured("the test passwords are inside the password profile")
    }
    #[cfg(feature = "testing")]
    use crate::application::test_fixtures::build_test_service_with_probe;
    use crate::{
        application::test_fixtures::{
            TestService, build_test_service, build_test_service_with_executor,
        },
        runtime::{FilledCpuPlace, single_worker_executor},
    };

    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn user_creation_storage_failure_keeps_user_absent() {
        let probe = ConsensusTestProbe::default();
        let TestService {
            service,
            registry,
            path,
        } = build_test_service_with_probe(false, probe.clone()).await;
        let user = UserName::parse("report_user").expect("valid test user name");
        probe.storage_fault().fail_next(
            "initialize-user-directory:report_user".to_string(),
            StorageBoundary::BeforeCommit,
        );

        let result = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: user.clone(),
                    password: "secret-password".to_string(),
                },
                false,
            ))
            .await;
        assert!(!result.succeeded(), "{result:?}");
        assert!(result.message.contains("consensus storage"), "{result:?}");
        assert!(service.inner.consensus.current_user(&user).await.is_none());

        drop(service);
        drop(registry);
        let _ = std::fs::remove_dir_all(path);
    }

    #[nervix_primitives::test]
    async fn user_creation_retries_preserve_the_admitted_credentials() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let direct_name = UserName::parse("direct_user")
            .assured("the test user name is an identifier-shaped literal");

        let created = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: direct_name.clone(),
                    password: "direct-user-secret".to_string(),
                },
                false,
            ))
            .await;
        assert!(
            created.succeeded(),
            "user creation must succeed: {created:?}"
        );
        let duplicate = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: direct_name,
                    password: "ignored-user-secret".to_string(),
                },
                true,
            ))
            .await;
        assert!(
            duplicate.succeeded(),
            "idempotent creation must succeed: {duplicate:?}"
        );
        assert!(duplicate.found_existing());

        let retained_name = UserName::parse("retained_user")
            .assured("the test user name is an identifier-shaped literal");
        let actor_credentials = BasicAuthCredentials {
            username: "direct_user".to_string(),
            password: "direct-user-secret".to_string(),
        };
        let authenticated = service
            .authenticate_basic_credentials(&actor_credentials)
            .await
            .assured("the bootstrapped user authenticates");
        let mut subscriptions = crate::application::subscription::SessionSubscriptions::for_user(
            authenticated.account_id(),
            authenticated.user().clone(),
        );
        let admission = crate::application::session::admission::RequestAdmission::default();
        let reference = crate::application::test_fixtures::test_execution_reference();
        let request = nervix_client_wire::CommandRequest {
            query: "CREATE USER retained_user WITH PASSWORD 'retained-user-secret'".to_string(),
            domain: None,
            execution_reference: reference.clone(),
            expected_transaction_position: None,
            expected_preview: None,
        };
        let applied = service
            .process_command(
                request.clone(),
                &mut subscriptions,
                &admission,
                Some(authenticated.revision()),
                &mut crate::application::command_result::discard_command_record,
            )
            .await
            .assured("the test command is not cancelled")
            .result;
        assert!(
            applied.succeeded(),
            "admitted user creation must succeed: {applied:?}"
        );

        let resumed = service
            .process_command(
                request,
                &mut subscriptions,
                &admission,
                Some(authenticated.revision()),
                &mut crate::application::command_result::discard_command_record,
            )
            .await
            .assured("the retry command is not cancelled")
            .result;
        assert_eq!(resumed, applied);

        let conflicting_retry = nervix_client_wire::CommandRequest {
            query: "CREATE USER retained_user WITH PASSWORD 'different-user-secret'".to_string(),
            domain: None,
            execution_reference: reference,
            expected_transaction_position: None,
            expected_preview: None,
        };
        let rejected_retry = service
            .process_command(
                conflicting_retry,
                &mut subscriptions,
                &admission,
                Some(authenticated.revision()),
                &mut crate::application::command_result::discard_command_record,
            )
            .await
            .assured("the conflicting retry is not cancelled")
            .result;
        assert!(!rejected_retry.succeeded(), "{rejected_retry:?}");

        let if_not_exists = nervix_client_wire::CommandRequest {
            query: "CREATE USER IF NOT EXISTS retained_user WITH PASSWORD 'different-user-secret'"
                .to_string(),
            domain: None,
            execution_reference: crate::application::test_fixtures::test_execution_reference(),
            expected_transaction_position: None,
            expected_preview: None,
        };
        let ignored_conflict = service
            .process_command(
                if_not_exists,
                &mut subscriptions,
                &admission,
                Some(authenticated.revision()),
                &mut crate::application::command_result::discard_command_record,
            )
            .await
            .assured("the IF NOT EXISTS command is not cancelled")
            .result;
        assert!(ignored_conflict.succeeded(), "{ignored_conflict:?}");
        assert!(ignored_conflict.found_existing());

        let duplicate_create = nervix_client_wire::CommandRequest {
            query: "CREATE USER retained_user WITH PASSWORD 'different-user-secret'".to_string(),
            domain: None,
            execution_reference: crate::application::test_fixtures::test_execution_reference(),
            expected_transaction_position: None,
            expected_preview: None,
        };
        let rejected_conflict = service
            .process_command(
                duplicate_create,
                &mut subscriptions,
                &admission,
                Some(authenticated.revision()),
                &mut crate::application::command_result::discard_command_record,
            )
            .await
            .assured("the duplicate create is not cancelled")
            .result;
        assert!(!rejected_conflict.succeeded());
        assert!(rejected_conflict.message.contains("already exists"));
        assert!(
            service
                .inner
                .consensus
                .current_user(&retained_name)
                .await
                .is_some()
        );

        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn credentials_the_node_could_not_verify_are_answered_as_unavailable() {
        assert_eq!(
            GrpcAuthenticationError::status(Report::new(GrpcAuthenticationError::Busy)).code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            GrpcAuthenticationError::status(Report::new(GrpcAuthenticationError::Failed)).code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            busy_authentication_response().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn credential_operations_charge_one_profile_digest() {
        assert_eq!(
            64,
            OperationLimits::default().credential_working_bytes.as_u64()
        );
    }

    #[nervix_primitives::test]
    async fn passwords_are_hashed_and_verified_behind_the_password_semaphore() {
        let executor = Executor::new(ExecutionConfig {
            budgets: MemoryBudgets {
                credentials: ByteUnit::Byte(64),
                ..Default::default()
            },
            ..Default::default()
        })
        .assured("one profile digest is enough working memory for password operations");
        let password_credential = hash_password(
            &executor,
            user_password("hashed-test-secret"),
            PasswordCost::try_from(210000).assured("the test cost is within its definition"),
        )
        .await
        .expect("the password semaphore admits the hash");
        let matched = verify_password_credential(
            &executor,
            password_credential,
            user_password("hashed-test-secret"),
        )
        .await
        .expect("the password semaphore admits the verification");

        assert!(matched);
        let snapshot = executor.snapshot();
        let password = snapshot.semaphore(CpuSemaphore::Password);
        assert_eq!(password.admitted, 2);
        assert_eq!(password.completed, 2);
        assert_eq!(snapshot.credentials_memory.granted, 2);
        assert_eq!(snapshot.credentials_memory.reserved_bytes, 0);
    }

    /// A node whose password permit is held holds a verification back and judges nothing while it
    /// waits: no attempt is paced, an abandoned verification is no attempt at all, and the
    /// credentials are accepted once the permit frees.
    #[nervix_primitives::test]
    async fn a_node_without_room_to_verify_credentials_waits_without_judging_them() {
        let executor = single_worker_executor();
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service_with_executor(false, executor.clone()).await;
        let created = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("busy_user")
                        .assured("the test user name is an identifier-shaped literal"),
                    password: "busy-user-secret".to_string(),
                },
                false,
            ))
            .await;
        assert!(
            created.succeeded(),
            "user creation must succeed: {created:?}"
        );
        let credentials = BasicAuthCredentials {
            username: "busy_user".to_string(),
            password: "busy-user-secret".to_string(),
        };

        let filled = FilledCpuPlace::fill(&executor, CpuSemaphore::Password).await;
        let mut waiting = std::pin::pin!(service.authenticate_basic_credentials(&credentials));
        assert!(
            nervix_primitives::time::timeout(
                std::time::Duration::from_millis(200),
                waiting.as_mut()
            )
            .await
            .is_err(),
            "a held password permit holds the verification back instead of refusing it"
        );
        // Nothing judged the credentials, so the user is not paced as after a failed attempt.
        assert!(service.inner.authentication_pacing.is_empty().await);

        let unknown = BasicAuthCredentials {
            username: "unknown_user".to_string(),
            password: "busy-user-secret".to_string(),
        };
        {
            let abandoned = service.authenticate_basic_credentials(&unknown);
            assert!(
                nervix_primitives::time::timeout(std::time::Duration::from_millis(200), abandoned)
                    .await
                    .is_err(),
                "a name that names no user waits for the permit too"
            );
        }
        assert!(
            service.inner.authentication_pacing.is_empty().await,
            "an abandoned verification judged nothing"
        );

        filled.release().await;
        let authenticated = waiting
            .await
            .assured("the waiting valid credentials authenticate once the password permit returns");
        assert_eq!(
            authenticated.user(),
            &UserName::parse("busy_user").assured("the name parsed above")
        );
        let _ = std::fs::remove_dir_all(&path);
    }

    /// The credentials work an executor has done.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct CredentialsWork {
        /// Jobs the password semaphore admitted.
        jobs: u64,
        /// Charges the credentials memory granted.
        charges: u64,
    }

    impl CredentialsWork {
        fn of(executor: &Executor) -> Self {
            let snapshot = executor.snapshot();
            Self {
                jobs: snapshot.semaphore(CpuSemaphore::Password).admitted,
                charges: snapshot.credentials_memory.granted,
            }
        }

        fn after_one_verification(self) -> Self {
            Self {
                jobs: self.jobs.checked_add(1).assured("a test admits few jobs"),
                charges: self
                    .charges
                    .checked_add(1)
                    .assured("a test grants few charges"),
            }
        }
    }

    #[test]
    fn diagnostic_format_omits_the_presented_password() {
        let credentials = BasicAuthCredentials {
            username: "known_user".to_string(),
            password: "diagnostic-password-marker".to_string(),
        };
        assert!(
            !format!("{credentials:?}").contains(&credentials.password),
            "diagnostic formatting exposed the password"
        );
    }

    #[test]
    fn password_padding_preserves_total_work_at_the_cost_boundaries() {
        let floor = nervix_models::PasswordIterations::MINIMUM;
        for captured in [floor, 210_000, 1_000_000] {
            let work = PasswordCost::try_from(captured).expect("valid published cost");
            for cost in [floor, captured] {
                let verification = PasswordCost::try_from(cost).expect("valid admitted cost");
                let padding = authentication_padding(work, verification);
                assert_eq!(cost + u64::from(padding.get().get()), captured + floor);
            }
        }
    }

    /// Every cost the cluster accepts is a count the boundary accepts, and the padding's minimum is
    /// the cluster's floor, so no calculation falls outside the module's approval.
    #[test]
    fn the_cluster_cost_floor_is_the_module_iteration_floor() {
        assert_eq!(
            nervix_models::PasswordIterations::MINIMUM,
            u64::from(Iterations::MINIMUM)
        );
    }

    /// No account holds a password outside the profile, so one is refused for every name, the way a
    /// wrong password is, before any password work.
    #[nervix_primitives::test]
    async fn a_password_outside_the_profile_is_refused_without_password_work() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let created = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("profile_user")
                        .assured("the test user name is an identifier-shaped literal"),
                    password: "profile-user-secret".to_string(),
                },
                false,
            ))
            .await;
        assert!(
            created.succeeded(),
            "user creation must succeed: {created:?}"
        );
        let executor = service.inner.runtime.executor().clone();

        for (username, password) in [
            ("profile_user", "fourteen-chars".to_string()),
            ("profile_user", "p".repeat(129)),
            ("unknown_user", "fourteen-chars".to_string()),
            ("not a user name", "fourteen-chars".to_string()),
        ] {
            let presented = BasicAuthCredentials {
                username: username.to_string(),
                password,
            };
            let before = CredentialsWork::of(&executor);
            assert_eq!(
                service.authenticate(Some(&presented)).await.map(|_| ()),
                Err(AuthenticationRefusal::Rejected),
                "{username:?} does not authenticate"
            );
            assert_eq!(
                CredentialsWork::of(&executor),
                before,
                "{username:?} costs the node no password work"
            );
        }
        let _ = std::fs::remove_dir_all(&path);
    }

    #[nervix_primitives::test]
    async fn user_creation_refuses_a_password_outside_the_profile_before_any_work() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let name = UserName::parse("short_user")
            .assured("the test user name is an identifier-shaped literal");
        let executor = service.inner.runtime.executor().clone();
        let before = CredentialsWork::of(&executor);
        let refused = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: name.clone(),
                    password: "fourteen-chars".to_string(),
                },
                false,
            ))
            .await;
        assert!(!refused.succeeded(), "{refused:?}");
        assert!(
            refused
                .message
                .contains("a password needs at least 15 characters"),
            "{refused:?}"
        );
        assert_eq!(CredentialsWork::of(&executor), before);
        assert!(service.inner.consensus.current_user(&name).await.is_none());
        let _ = std::fs::remove_dir_all(&path);
    }

    #[nervix_primitives::test]
    async fn every_presented_name_costs_the_credentials_work_of_one_verification() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        let created = service
            .create_user(CreateStatement::new(
                CreateUser {
                    labels: nervix_models::EntityLabels::default(),
                    name: UserName::parse("known_user")
                        .assured("the test user name is an identifier-shaped literal"),
                    password: "known-user-secret".to_string(),
                },
                false,
            ))
            .await;
        assert!(
            created.succeeded(),
            "user creation must succeed: {created:?}"
        );
        let executor = service.inner.runtime.executor().clone();

        for presented in [
            BasicAuthCredentials {
                username: "known_user".to_string(),
                password: "wrong-user-secret".to_string(),
            },
            BasicAuthCredentials {
                username: "unknown_user".to_string(),
                password: "any-user-secret".to_string(),
            },
            BasicAuthCredentials {
                username: "not a user name".to_string(),
                password: "any-user-secret".to_string(),
            },
        ] {
            let before = CredentialsWork::of(&executor);
            let refused = service.authenticate(Some(&presented)).await;
            assert_eq!(
                refused.map(|_| ()),
                Err(AuthenticationRefusal::Rejected),
                "{:?} does not authenticate",
                presented.username
            );
            assert_eq!(
                CredentialsWork::of(&executor),
                before.after_one_verification(),
                "{:?} costs the node one verification",
                presented.username
            );
        }

        let before = CredentialsWork::of(&executor);
        let missing = service.authenticate(None).await;
        assert_eq!(missing.map(|_| ()), Err(AuthenticationRefusal::Missing));
        assert_eq!(
            CredentialsWork::of(&executor),
            before,
            "a call without credentials has nothing to verify"
        );
        let _ = std::fs::remove_dir_all(&path);
    }

    #[nervix_primitives::test]
    async fn unknown_names_are_paced_after_their_first_refusal() {
        let TestService {
            service,
            registry: _registry,
            path,
        } = build_test_service(false).await;
        for username in ["unknown_user", "not a user name"] {
            let credentials = BasicAuthCredentials {
                username: username.to_string(),
                password: "any-user-secret".to_string(),
            };
            assert_eq!(
                service.authenticate(Some(&credentials)).await.map(|_| ()),
                Err(AuthenticationRefusal::Rejected)
            );
            let started = nervix_primitives::time::Instant::now();
            for _ in 0..21 {
                nervix_primitives::task::consume_budget().await;
                assert_eq!(
                    service.authenticate(Some(&credentials)).await.map(|_| ()),
                    Err(AuthenticationRefusal::Rejected)
                );
            }
            assert!(
                started.elapsed() >= Duration::from_secs(1),
                "repeated refusals for {username:?} must wait on that name's quota"
            );
        }
        tokio::fs::remove_dir_all(&path)
            .await
            .discarded("the test's temporary database is cleaned up on a best-effort basis");
    }
}
