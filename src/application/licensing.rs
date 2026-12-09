//! Leader-owned licensing requests and committed time coordination.
//!
//! Layer: control plane.
//! - **Owns.** Activation, refresh, retry and deadline proposal lifetimes.
//! - **Depends on.** Typed protocol requests, consensus, node DNS/TLS and policy observations.
//! - **Must not know.** Private keys, raw parsing or graph execution internals.

mod basis;
mod client;
mod clock;
mod coordinator;
mod notifications;
mod operations;
mod request_turn;
pub(in crate::application) mod stop_gate;
mod stream;
mod transition_notices;
pub(in crate::application) use coordinator::run;
pub(in crate::application) use request_turn::LicensingRequests;
pub(in crate::application) use transition_notices::run as run_notices;
pub mod test_support;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_consensus::{
    CommandExecutionEffect, ConsensusError, LeaderTenure, LeadershipObservation,
    LicenseDecisionError, ReceivedLicenseDecision,
};
use nervix_execution::{CpuForm, CpuSemaphore, MemoryClass};
use nervix_licensing_protocol::{
    problems::ProblemKind,
    requests::{RefreshState, Secret},
};
use nervix_models::{ActivateLicense, CommandExecutionReference};
use notifications::{RefreshHint, RefreshTrigger};
pub use test_support::ConfiguredLicensingTestSupport;
use thiserror::Error;

use super::session_service::SessionServiceImpl;

#[derive(Debug, Error)]
pub(super) enum LicensingOperationError {
    #[error("cluster licensing identity is not initialized")]
    Uninitialized,
    #[error("licensing protocol request failed")]
    Request,
    #[error("licensing response was rejected by the cluster")]
    Rejected,
    #[error("licensing operation could not acquire its execution reservation")]
    Admission,
    #[error("licensing verification could not execute")]
    Execution,
    #[error("licensing consensus proposal failed")]
    Consensus,
    /// This node could not act as the leader the operation needs: it could not write one of the
    /// operation's steps, or its leadership ended while the licensing service's answer was
    /// outstanding. Neither the service nor the cluster refused anything, so a node that can write
    /// as the leader repeats or resumes the operation.
    #[error("this node could not act as the leader the licensing operation needs")]
    LeadershipLost { observed: LeadershipObservation },
    #[error("the cluster no longer holds the activation this refresh was for")]
    Superseded,
}

impl LicensingOperationError {
    /// The report of an operation consensus ended. One that ended because this node cannot act as
    /// the leader keeps what the node observed about leadership.
    fn consensus(report: Report<ConsensusError>) -> Report<Self> {
        let context = match report.current_context() {
            ConsensusError::LeadershipLost { observed } => Self::LeadershipLost {
                observed: observed.clone(),
            },
            _ => Self::Consensus,
        };
        report.change_context(context)
    }

    /// The report of an operation whose request to the licensing service failed. A request that
    /// ended with its leadership tenure keeps what this node observed about leadership.
    fn request(report: Report<client::LicensingRequestError>) -> Report<Self> {
        let context = match report.current_context() {
            client::LicensingRequestError::Leadership { observed } => Self::LeadershipLost {
                observed: observed.clone(),
            },
            _ => Self::Request,
        };
        report.change_context(context)
    }

    /// Whether the operation ended because this node could not act as the leader, which decides
    /// nothing about the operation.
    fn is_leadership_loss(&self) -> bool {
        matches!(self, Self::LeadershipLost { .. })
    }
}

/// What a refresh did with the activation it was for.
enum RefreshOutcome {
    /// A newer verified decision committed, or an automatic refresh found none needed.
    Done,
    /// The cluster no longer holds the activation: an operator's release, which commits without
    /// the request turn, ended it while the refresh waited.
    Superseded,
}

impl SessionServiceImpl {
    /// The effect an `ACTIVATE LICENSE` is admitted with, or the answer of one that is not admitted.
    pub(in crate::application) async fn prepare_license_activation(
        &self,
        reference: &CommandExecutionReference,
        activate: &ActivateLicense,
    ) -> Result<CommandExecutionEffect, Box<super::command_result::CommandResult>> {
        match self.request_license_activation(reference, activate).await {
            Ok(effect) => Ok(effect),
            Err(error) => {
                let refused = self.licensing_failure_response("", &error).await;
                Err(Box::new(refused))
            }
        }
    }

    /// Asks the licensing service for the activation and verifies the decision it answers with.
    async fn request_license_activation(
        &self,
        reference: &CommandExecutionReference,
        activate: &ActivateLicense,
    ) -> Result<CommandExecutionEffect, Report<LicensingOperationError>> {
        let _turn = self.inner.licensing_requests.background().await;
        self.confirm_license_release().await?;
        let basis = self.operation_basis().await?;
        // An ephemeral activation whose stop gate closed activates again (specification §7.6);
        // every other existing activation refuses a new one.
        if let nervix_consensus::LicensingMode::Activated(_) = basis.state.record.mode
            && basis.state.record.processing_stop().is_none()
        {
            return Err(
                Report::new(nervix_consensus::LicenseDecisionError::AlreadyActivated)
                    .change_context(LicensingOperationError::Rejected),
            );
        }
        let license_key_id = public_key_id(&activate.license_key)
            .change_context(LicensingOperationError::Request)?;
        let client = client::LicensingClient::new(self)
            .await
            .change_context(LicensingOperationError::Request)?;
        let mut request_id = activation_request_id(reference)?;
        let mut adoption_id = None;
        let first = client
            .perform(
                &basis,
                client::Operation::Create {
                    kind: activate.kind,
                    license_key: Secret::new(activate.license_key.clone()),
                },
                request_id,
            )
            .await;
        let response = match first {
            Ok(response) => response,
            Err(error) => match error.current_context() {
                client::LicensingRequestError::Refused {
                    kind: ProblemKind::AlreadyActivated { activation_id },
                } => {
                    adoption_id = Some(*activation_id);
                    request_id = clock::request_id(self.inner.runtime.fault_injection());
                    client
                        .perform(
                            &basis,
                            client::Operation::Refresh {
                                activation_id: *activation_id,
                                state: RefreshState::Adoption,
                            },
                            request_id,
                        )
                        .await
                        .map_err(LicensingOperationError::request)?
                }
                _ => return Err(LicensingOperationError::request(error)),
            },
        };
        let environment = client.environment;
        let received_at = clock::observe(self.inner.runtime.fault_injection());
        let executor = self.inner.runtime.executor();
        let reservation = executor
            .reserve(
                MemoryClass::Management,
                executor.limits().management_event_bytes.as_u64(),
            )
            .await
            .change_context(LicensingOperationError::Admission)?;
        let kind = activate.kind;
        let state = basis.state;
        let prepared = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                reservation,
                move |_reservation, cancellation| -> Result<CommandExecutionEffect, Report<LicensingOperationError>> {
                    cancellation
                        .check()
                        .change_context(LicensingOperationError::Execution)?;
                    let received = ReceivedLicenseDecision::from_response(
                        response,
                        received_at,
                        request_id,
                        &state.record.trust,
                        &environment,
                    )
                    .change_context(LicensingOperationError::Rejected)?;
                    let binding = state
                        .record
                        .prepare_activation(
                            &state.identity,
                            kind,
                            license_key_id,
                            &received,
                            &environment,
                        )
                        .change_context(LicensingOperationError::Rejected)?;
                    if adoption_id.is_some_and(|expected| binding.activation_id != expected) {
                        return Err(Report::new(nervix_consensus::LicenseDecisionError::Binding)
                            .change_context(LicensingOperationError::Rejected));
                    }
                    Ok(CommandExecutionEffect::ActivateLicense {
                        binding: Box::new(binding),
                        decision: Box::new(received),
                        outcome: None,
                    })
                },
            )
            .await
            .change_context(LicensingOperationError::Execution)?;
        match prepared {
            Ok(effect) => Ok(effect),
            Err(error) => {
                self.report_license_rejection(
                    if adoption_id.is_some() {
                        nervix_licensing_protocol::requests::Operation::Refresh
                    } else {
                        nervix_licensing_protocol::requests::Operation::Create
                    },
                    received_at,
                    &error,
                );
                Err(error)
            }
        }
    }

    pub(in crate::application) async fn refresh_license(
        &self,
    ) -> Result<(), Report<LicensingOperationError>> {
        let _turn = self.inner.licensing_requests.foreground().await;
        match self.refresh_license_once(RefreshTrigger::Explicit).await? {
            RefreshOutcome::Done => Ok(()),
            RefreshOutcome::Superseded => Err(Report::new(LicensingOperationError::Superseded)),
        }
    }

    async fn refresh_license_in_background(
        &self,
        hint: Option<RefreshHint>,
    ) -> Result<(), Report<LicensingOperationError>> {
        let _turn = self.inner.licensing_requests.background().await;
        match self
            .refresh_license_once(RefreshTrigger::Automatic(hint))
            .await?
        {
            RefreshOutcome::Done => {}
            RefreshOutcome::Superseded => {
                tracing::debug!("automatic licensing refresh ended with the activation it was for");
            }
        }
        Ok(())
    }

    async fn refresh_license_once(
        &self,
        trigger: RefreshTrigger,
    ) -> Result<RefreshOutcome, Report<LicensingOperationError>> {
        self.finish_cluster_key_rotation().await?;
        let basis = self.operation_basis().await?;
        let Some(operation) = client::refresh(&basis.state) else {
            // A release commits without the request turn, so an automatic refresh can take the
            // turn after the activation it was started for ended.
            if let RefreshTrigger::Automatic(_) = trigger {
                return Ok(RefreshOutcome::Superseded);
            }
            return Err(
                Report::new(nervix_consensus::LicenseDecisionError::NotActivated)
                    .change_context(LicensingOperationError::Rejected),
            );
        };
        let nervix_consensus::LicensingMode::Activated(activation) = &basis.state.record.mode
        else {
            unreachable!("refresh operation requires activation")
        };
        if let RefreshTrigger::Automatic(_) = trigger
            && !trigger.needs_refresh(
                &basis.state,
                clock::observe(self.inner.runtime.fault_injection()),
            )
        {
            return Ok(RefreshOutcome::Done);
        }
        let expected_revision = activation.decision.revision;
        let activation_id = activation.binding.activation_id;
        let request_id = clock::request_id(self.inner.runtime.fault_injection());
        let client = client::LicensingClient::new(self)
            .await
            .change_context(LicensingOperationError::Request)?;
        let response = match client.perform(&basis, operation, request_id).await {
            Ok(response) => response,
            Err(error)
                if matches!(
                    error.current_context(),
                    client::LicensingRequestError::Superseded
                ) =>
            {
                return Ok(RefreshOutcome::Superseded);
            }
            Err(error) => return Err(LicensingOperationError::request(error)),
        };
        let environment = client.environment;
        let received_at = clock::observe(self.inner.runtime.fault_injection());
        let held = basis.state.record.trust.clone();
        let executor = self.inner.runtime.executor();
        let reservation = executor
            .reserve(
                MemoryClass::Management,
                executor.limits().management_event_bytes.as_u64(),
            )
            .await
            .change_context(LicensingOperationError::Admission)?;
        let received = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                reservation,
                move |_reservation, cancellation| -> Result<ReceivedLicenseDecision, Report<LicensingOperationError>> {
                    cancellation
                        .check()
                        .change_context(LicensingOperationError::Execution)?;
                    let received = ReceivedLicenseDecision::from_response(
                        response,
                        received_at,
                        request_id,
                        &held,
                        &environment,
                    )
                    .change_context(LicensingOperationError::Rejected)?;
                    Ok(received)
                },
            )
            .await
            .change_context(LicensingOperationError::Execution)?;
        let received = match received {
            Ok(received) => received,
            Err(error) => {
                self.report_license_rejection(
                    nervix_licensing_protocol::requests::Operation::Refresh,
                    received_at,
                    &error,
                );
                return Err(error);
            }
        };
        let refresh = nervix_licensing_protocol::requests::Operation::Refresh;
        self.commit_licensing_trust(refresh, &basis.tenure, &received)
            .await?;
        // A release commits without the request turn. The decision applies in the order the
        // release's commit takes too, and only while the cluster still holds the activation it
        // refreshed, so a release that committed first is never reported as a refused decision.
        let order = self.inner.licensing_requests.activation_commit().await;
        let committed = self.inner.consensus.observer().licensing_snapshot();
        if !notifications::holds_activation(committed.initialized.as_ref(), activation_id) {
            return Ok(RefreshOutcome::Superseded);
        }
        let applied = self
            .inner
            .consensus
            .apply_license_decision(received, expected_revision)
            .await;
        drop(order);
        match applied {
            Ok(()) => {
                self.inner.licensing.record_request(
                    refresh,
                    crate::licensing::RequestEvent::Committed,
                    clock::observe(self.inner.runtime.fault_injection()),
                );
                tracing::info!("licensing decision refresh committed");
                Ok(RefreshOutcome::Done)
            }
            Err(error) => {
                let decided = self.leadership_loss(&basis.tenure, &error).is_none();
                let error = if decided
                    && error
                        .downcast_ref::<nervix_consensus::LicenseDecisionError>()
                        .is_some()
                {
                    error.change_context(LicensingOperationError::Rejected)
                } else {
                    self.unapplied_answer(refresh, &basis.tenure, error)
                };
                if !error.current_context().is_leadership_loss() {
                    self.report_license_rejection(
                        refresh,
                        clock::observe(self.inner.runtime.fault_injection()),
                        &error,
                    );
                }
                Err(error)
            }
        }
    }

    /// The report of a failed write that applies the licensing service's answer, for an operation
    /// that read its state in `tenure`. When leadership was lost, the cluster decided nothing about
    /// the answer, so only the connection that brought it is observed.
    fn unapplied_answer(
        &self,
        operation: nervix_licensing_protocol::requests::Operation,
        tenure: &LeaderTenure,
        error: Report<ConsensusError>,
    ) -> Report<LicensingOperationError> {
        let error = self.unwritten(tenure, error);
        if error.current_context().is_leadership_loss() {
            self.inner.licensing.record_request(
                operation,
                crate::licensing::RequestEvent::Unapplied,
                clock::observe(self.inner.runtime.fault_injection()),
            );
        }
        error
    }

    /// The answer to a licensing command whose operation failed. A node that could not act as the
    /// leader refuses the command, so its client repeats it, and a command already admitted stays
    /// pending under its reference. Every other failure is definitive.
    pub(in crate::application) async fn licensing_failure_response(
        &self,
        query: &str,
        error: &Report<LicensingOperationError>,
    ) -> super::command_result::CommandResult {
        if let LicensingOperationError::LeadershipLost { observed } = error.current_context() {
            tracing::debug!(error = %format_args!("{error:#}"), "licensing command needs a node that can act as the leader");
            return self.not_leader_response(query, observed.clone()).await;
        }
        super::model_mutation::command_error(format!("{error:#}"))
    }

    fn report_license_rejection(
        &self,
        operation: nervix_licensing_protocol::requests::Operation,
        at: nervix_models::Timestamp,
        error: &Report<LicensingOperationError>,
    ) {
        self.inner.licensing.record_request(
            operation,
            crate::licensing::RequestEvent::RejectedByCluster,
            at,
        );
        tracing::warn!(operation = operation.as_str(), error = %format_args!("{error:#}"), "licensing response rejected by cluster");
    }

    pub(in crate::application) async fn apply_license_activation(
        &self,
        reference: &CommandExecutionReference,
        decision_request_id: uuid::Uuid,
    ) -> super::command_result::CommandResult {
        let basis = match self.operation_basis().await {
            Ok(basis) => basis,
            Err(error) => return self.licensing_failure_response("", &error).await,
        };
        if let Some(outcome) = self.licensing_command_result(reference).await {
            return match outcome {
                Ok(()) => super::model_mutation::command_ok("License activated".to_owned()),
                Err(error) => self.licensing_failure_response("", &error).await,
            };
        }
        let creation_id = match activation_request_id(reference) {
            Ok(id) => id,
            Err(error) => return super::model_mutation::command_error(format!("{error:#}")),
        };
        let operation = if decision_request_id == creation_id {
            nervix_licensing_protocol::requests::Operation::Create
        } else {
            nervix_licensing_protocol::requests::Operation::Refresh
        };
        match self
            .inner
            .consensus
            .activate_license(reference.clone())
            .await
        {
            Ok(()) => {
                self.inner.licensing.record_request(
                    operation,
                    crate::licensing::RequestEvent::Committed,
                    clock::observe(self.inner.runtime.fault_injection()),
                );
                tracing::info!("license activation committed");
                super::model_mutation::command_ok("License activated".to_owned())
            }
            Err(error) => {
                let error = self.unwritten(&basis.tenure, error);
                // After a leadership loss the admitted command still owns the verified decision.
                // Its recovery can apply that decision once the leader has authority to write.
                if !error.current_context().is_leadership_loss() {
                    // The state machine can finish this reference after we read its effect.
                    if let Some(LicenseDecisionError::ActivationExecutionMissing) =
                        error.downcast_ref::<LicenseDecisionError>()
                        && let Some(execution) = self
                            .inner
                            .consensus
                            .current_command_execution(reference)
                            .await
                        && !execution.is_applying()
                    {
                        return match self
                            .result_from_finished_execution(reference, execution)
                            .await
                        {
                            Ok(result) => result,
                            Err(result) => *result,
                        };
                    }
                    self.report_license_rejection(
                        operation,
                        clock::observe(self.inner.runtime.fault_injection()),
                        &error,
                    );
                }
                self.licensing_failure_response("", &error).await
            }
        }
    }
}

fn public_key_id(key: &str) -> Result<String, Report<client::LicensingRequestError>> {
    let invalid = || Report::new(client::LicensingRequestError::LicenseKey);
    let body = key.strip_prefix("NVXK-").ok_or_else(invalid)?;
    let (id, secret) = body.split_once('-').ok_or_else(invalid)?;
    if id.len() != 8
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || (b'2'..=b'7').contains(&byte))
        || secret.is_empty()
    {
        return Err(invalid());
    }
    Ok(id.to_owned())
}

fn activation_request_id(
    reference: &CommandExecutionReference,
) -> Result<uuid::Uuid, Report<LicensingOperationError>> {
    reference
        .retry_issued_at()
        .change_context(LicensingOperationError::Request)?;
    Ok(uuid::Uuid::parse_str(reference.as_str())
        .assured("retry_issued_at checked this UUIDv7 reference"))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use nervix_models::ClusterNodeName;

    use super::*;
    use crate::application::test_fixtures::{TestService, build_test_service};

    /// The service of a cluster's only node, whose licensing record is installed.
    pub(super) async fn leading_service() -> (SessionServiceImpl, PathBuf) {
        let TestService { service, path, .. } = build_test_service(false).await;
        service
            .inner
            .consensus
            .install_cluster_identity(clock::observe(service.inner.runtime.fault_injection()))
            .await
            .assured("the fixture's leader installs its identity");
        (service, path)
    }

    #[test]
    fn an_operation_that_needs_a_leader_keeps_what_the_node_observed_about_leadership() {
        let successor = ClusterNodeName::parse("node-2").assured("the test node name is valid");
        for observed in [
            LeadershipObservation::Leader(successor),
            LeadershipObservation::NoLeader,
            LeadershipObservation::UnconfirmedLease { term: 3 },
        ] {
            let refused =
                LicensingOperationError::consensus(Report::new(ConsensusError::LeadershipLost {
                    observed: observed.clone(),
                }));
            let ended = LicensingOperationError::request(Report::new(
                client::LicensingRequestError::Leadership {
                    observed: observed.clone(),
                },
            ));
            for error in [refused, ended] {
                let context = error.current_context();
                assert!(context.is_leadership_loss(), "{error:#}");
                assert!(
                    matches!(context, LicensingOperationError::LeadershipLost { observed: kept } if kept == &observed),
                    "{error:#}"
                );
            }
        }
    }

    #[test]
    fn a_refused_or_failed_operation_is_no_leadership_loss() {
        let refused = LicensingOperationError::consensus(
            Report::new(nervix_consensus::LicenseDecisionError::Binding).change_context(
                ConsensusError::Conflict(nervix_consensus::ConsensusConflict::LicenseDecision {
                    reason: nervix_consensus::LicenseDecisionError::Binding,
                }),
            ),
        );
        assert!(matches!(
            refused.current_context(),
            LicensingOperationError::Consensus
        ));
        assert!(!refused.current_context().is_leadership_loss());
        let service =
            LicensingOperationError::request(Report::new(client::LicensingRequestError::Refused {
                kind: ProblemKind::LicenseKeyRevoked,
            }));
        assert!(matches!(
            service.current_context(),
            LicensingOperationError::Request
        ));
        assert!(!service.current_context().is_leadership_loss());
    }

    #[test]
    fn activation_reference_is_checked_before_network_work() {
        for value in ["fixture-reference", "00000000-0000-4000-8000-000000000001"] {
            let reference =
                CommandExecutionReference::parse(value).assured("reference syntax is valid");
            assert!(activation_request_id(&reference).is_err());
        }
        let id = uuid::Builder::from_unix_timestamp_millis(1_700_000_000_000, &[0; 10]).into_uuid();
        let reference = CommandExecutionReference::parse(id.to_string())
            .assured("UUID reference syntax is valid");
        assert_eq!(
            activation_request_id(&reference).assured("checked UUIDv7 is accepted"),
            id
        );
    }
}
