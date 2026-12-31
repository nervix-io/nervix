//! Execute durable key rotation and notify the service of committed releases.
//!
//! Layer: control plane.
//! - **Owns.** Foreground operation results and leadership-scoped resumption of committed work.
//! - **Depends on.** Consensus operation proposals, bounded request transport and response decoding.
//! - **Must not know.** Private keys, policy arithmetic or storage representations.

use error_stack::{Report, ResultExt as _};
use nervix_consensus::{
    ActivationBinding, CommandExecution, CommandExecutionEffect, LeaderTenure,
    LeadershipObservation, LicensingMode, ReceivedLicenseDecision,
};
use nervix_execution::{CpuForm, CpuSemaphore, MemoryClass};
use nervix_licensing_protocol::{
    documents::DecisionResponse, problems::ProblemKind, requests::Operation,
};
use nervix_models::CommandExecutionReference;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("licensing service refused the request: {code}", code = .code.as_str())]
struct CommittedLicensingRefusal {
    code: nervix_licensing_protocol::problems::ProblemCode,
}

use super::{LicensingOperationError, activation_request_id, basis::OperationBasis, client, clock};
use crate::application::{
    command_result::CommandResult, model_mutation::command_ok, session_service::SessionServiceImpl,
};

impl SessionServiceImpl {
    /// How the cluster decided the durable command `reference`, or nothing while it is still to be
    /// decided.
    ///
    /// A command asks after it has its basis. If its record ended, another leader ended it while this
    /// run waited, for its turn for example. Then this run decides nothing, and the command is
    /// answered from its record once it is repeated.
    pub(super) async fn licensing_command_result(
        &self,
        reference: &CommandExecutionReference,
    ) -> Option<Result<(), Report<LicensingOperationError>>> {
        let execution = self
            .inner
            .consensus
            .current_command_execution(reference)
            .await;
        let Some(effect) = execution.as_ref().and_then(CommandExecution::effect) else {
            return Some(Err(Report::new(LicensingOperationError::LeadershipLost {
                observed: LeadershipObservation::NoLeader,
            })));
        };
        let outcome = match effect {
            CommandExecutionEffect::RotateLicenseClusterKey { outcome, .. }
            | CommandExecutionEffect::ReleaseLicense { outcome, .. }
            | CommandExecutionEffect::ActivateLicense { outcome, .. } => *outcome,
            _ => None,
        }?;
        Some(match outcome {
            nervix_consensus::LicensingCommandOutcome::Applied => Ok(()),
            nervix_consensus::LicensingCommandOutcome::Refused { code } => {
                Err(Report::new(CommittedLicensingRefusal { code })
                    .change_context(LicensingOperationError::Request))
            }
        })
    }

    /// Waits until this node caught up as the leader, or answers as a node that cannot act as one.
    pub(in crate::application) async fn licensing_caught_up(
        &self,
    ) -> Result<(), Box<CommandResult>> {
        match self.operation_basis().await {
            Ok(_) => Ok(()),
            Err(error) => Err(Box::new(self.licensing_failure_response("", &error).await)),
        }
    }

    /// The effect a `ROTATE LICENSE CLUSTER KEY` is admitted with, or the answer of one that is not
    /// admitted.
    pub(in crate::application) async fn prepare_cluster_key_rotation(
        &self,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        match self.operation_basis().await {
            Ok(basis) => Ok(CommandExecutionEffect::RotateLicenseClusterKey {
                outcome: None,
                identity: Box::new(basis.state.identity),
            }),
            Err(error) => Err(Box::new(self.licensing_failure_response("", &error).await)),
        }
    }

    /// The effect a `RELEASE LICENSE` is admitted with, or the answer of one that is not admitted.
    pub(in crate::application) async fn prepare_license_release(
        &self,
    ) -> Result<CommandExecutionEffect, Box<CommandResult>> {
        match self.released_activation().await {
            Ok(binding) => Ok(CommandExecutionEffect::ReleaseLicense {
                outcome: None,
                binding: Box::new(binding),
            }),
            Err(error) => Err(Box::new(self.licensing_failure_response("", &error).await)),
        }
    }

    /// The activation a release asked for now gives back.
    async fn released_activation(
        &self,
    ) -> Result<ActivationBinding, Report<LicensingOperationError>> {
        let basis = self.operation_basis().await?;
        let LicensingMode::Activated(activation) = &basis.state.record.mode else {
            return Err(
                Report::new(nervix_consensus::LicenseDecisionError::NotActivated)
                    .change_context(LicensingOperationError::Rejected),
            );
        };
        Ok(activation.binding.clone())
    }

    pub(in crate::application) async fn rotate_license_cluster_key(
        &self,
        reference: &CommandExecutionReference,
        identity: nervix_consensus::ClusterIdentity,
    ) -> CommandResult {
        let result = async {
            let _turn = self.inner.licensing_requests.foreground().await;
            let basis = self.operation_basis().await?;
            if let Some(result) = self.licensing_command_result(reference).await {
                return result;
            }
            let request_id = activation_request_id(reference)?;
            if let Some(rotation) = &basis.state.rotation
                && rotation.request_id != request_id
            {
                self.finish_cluster_key_rotation().await?;
            }
            // A release commits without the request turn. Starting the rotation in the order a
            // release's commit takes keeps a release from committing beside a rotation it did
            // not finish first.
            let order = self.inner.licensing_requests.activation_commit().await;
            let begun = self
                .inner
                .consensus
                .begin_cluster_key_rotation(
                    identity,
                    reference.clone(),
                    request_id,
                    clock::observe(self.inner.runtime.fault_injection()),
                )
                .await;
            drop(order);
            begun.map_err(|error| self.unwritten(&basis.tenure, error))?;
            if let Some(result) = self.licensing_command_result(reference).await {
                return result;
            }
            self.finish_cluster_key_rotation().await?;
            self.licensing_command_result(reference)
                .await
                .unwrap_or(Ok(()))
        }
        .await;
        match result {
            Ok(()) => command_ok("License cluster key rotated".to_owned()),
            Err(error) => self.licensing_failure_response("", &error).await,
        }
    }

    pub(in crate::application) async fn release_license(
        &self,
        reference: &CommandExecutionReference,
        binding: ActivationBinding,
    ) -> CommandResult {
        match self.commit_license_release(reference, binding).await {
            Ok(()) => command_ok("License released; awaiting service confirmation".to_owned()),
            Err(error) => self.licensing_failure_response("", &error).await,
        }
    }

    /// Commit an operator's release without the request turn, so it never waits behind a request
    /// to the licensing service, an automatic refresh retrying an unreachable service included.
    /// Only a key rotation still pending is finished first, through the service, under the turn.
    async fn commit_license_release(
        &self,
        reference: &CommandExecutionReference,
        binding: ActivationBinding,
    ) -> Result<(), Report<LicensingOperationError>> {
        // A node that has not caught up yet waits here, before it takes the order.
        self.operation_basis().await?;
        if let Some(result) = self.licensing_command_result(reference).await {
            return result;
        }
        let request_id = activation_request_id(reference)?;
        let order = self.inner.licensing_requests.activation_commit().await;
        let basis = self.operation_basis().await?;
        if let Some(result) = self.licensing_command_result(reference).await {
            return result;
        }
        if basis.state.rotation.is_none() {
            return self
                .commit_released_activation(&basis.tenure, binding, reference, request_id)
                .await;
        }
        // The order is never held while waiting for the turn, which its holders take first.
        drop(order);
        let _turn = self.inner.licensing_requests.foreground().await;
        let basis = self.operation_basis().await?;
        if let Some(result) = self.licensing_command_result(reference).await {
            return result;
        }
        self.finish_cluster_key_rotation().await?;
        let _order = self.inner.licensing_requests.activation_commit().await;
        self.commit_released_activation(&basis.tenure, binding, reference, request_id)
            .await
    }

    /// Commits the release of an operation that read its state in `tenure`.
    async fn commit_released_activation(
        &self,
        tenure: &LeaderTenure,
        binding: ActivationBinding,
        reference: &CommandExecutionReference,
        request_id: Uuid,
    ) -> Result<(), Report<LicensingOperationError>> {
        self.inner
            .consensus
            .release_license(
                binding,
                reference.clone(),
                request_id,
                clock::observe(self.inner.runtime.fault_injection()),
            )
            .await
            .map_err(|error| self.unwritten(tenure, error))
    }

    /// The request turn serializes resumption with foreground activation/refresh commands.
    pub(super) async fn resume_licensing_operations(
        &self,
    ) -> Result<(), Report<LicensingOperationError>> {
        let _turn = self.inner.licensing_requests.background().await;
        self.finish_cluster_key_rotation().await?;
        self.confirm_license_release().await
    }

    pub(super) async fn finish_cluster_key_rotation(
        &self,
    ) -> Result<(), Report<LicensingOperationError>> {
        let basis = self.operation_basis().await?;
        let Some(rotation) = &basis.state.rotation else {
            return Ok(());
        };
        let request_id = rotation.request_id;
        let Some(operation) = client::rotation(&basis.state) else {
            return Ok(());
        };
        let client = client::LicensingClient::new(self)
            .await
            .change_context(LicensingOperationError::Request)?;
        let response = match client.perform(&basis, operation, request_id).await {
            Ok(response) => response,
            Err(error) => {
                if let client::LicensingRequestError::Refused { kind } = error.current_context()
                    && !kind.code().retryable()
                {
                    self.inner
                        .consensus
                        .abandon_cluster_key_rotation(
                            rotation.reference.clone(),
                            request_id,
                            kind.code(),
                        )
                        .await
                        .map_err(|error| self.unwritten(&basis.tenure, error))?;
                }
                return Err(LicensingOperationError::request(error));
            }
        };
        let received = self
            .receive_licensing_response(
                Operation::RotateKey,
                response,
                &basis,
                request_id,
                client.environment,
            )
            .await?;
        self.inner
            .consensus
            .complete_cluster_key_rotation(request_id, received)
            .await
            .map_err(|error| self.unapplied_answer(Operation::RotateKey, &basis.tenure, error))?;
        self.inner.licensing.record_request(
            Operation::RotateKey,
            crate::licensing::RequestEvent::Committed,
            clock::observe(self.inner.runtime.fault_injection()),
        );
        Ok(())
    }

    pub(super) async fn confirm_license_release(
        &self,
    ) -> Result<(), Report<LicensingOperationError>> {
        let basis = self.operation_basis().await?;
        let LicensingMode::Released(release) = &basis.state.record.mode else {
            return Ok(());
        };
        let Some(operation) = client::release(&basis.state) else {
            return Ok(());
        };
        let request_id = release.request_id;
        let client = client::LicensingClient::new(self)
            .await
            .change_context(LicensingOperationError::Request)?;
        let response = client.perform(&basis, operation, request_id).await;
        let decision = match response {
            Ok(response) => Some(
                self.receive_licensing_response(
                    Operation::Release,
                    response,
                    &basis,
                    request_id,
                    client.environment,
                )
                .await?,
            ),
            Err(error)
                if matches!(
                    error.current_context(),
                    client::LicensingRequestError::Refused {
                        kind: ProblemKind::ActivationUnknown
                    }
                ) =>
            {
                None
            }
            Err(error) => return Err(LicensingOperationError::request(error)),
        };
        self.inner
            .consensus
            .confirm_license_release(request_id, decision)
            .await
            .map_err(|error| self.unapplied_answer(Operation::Release, &basis.tenure, error))?;
        self.inner.licensing.record_request(
            Operation::Release,
            crate::licensing::RequestEvent::Committed,
            clock::observe(self.inner.runtime.fault_injection()),
        );
        Ok(())
    }

    async fn receive_licensing_response(
        &self,
        operation: Operation,
        response: DecisionResponse,
        basis: &OperationBasis,
        request_id: Uuid,
        environment: nervix_consensus::LicensingEnvironment,
    ) -> Result<ReceivedLicenseDecision, Report<LicensingOperationError>> {
        let held = basis.state.record.trust.clone();
        let received_at = clock::observe(self.inner.runtime.fault_injection());
        let executor = self.inner.runtime.executor();
        let reservation = executor
            .reserve(MemoryClass::Management, environment.document_bytes())
            .await
            .change_context(LicensingOperationError::Admission)?;
        let received = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                reservation,
                move |_reservation, cancellation| {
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
                    cancellation
                        .check()
                        .change_context(LicensingOperationError::Execution)?;
                    Ok::<_, Report<LicensingOperationError>>(received)
                },
            )
            .await
            .change_context(LicensingOperationError::Execution)??;
        self.commit_licensing_trust(operation, &basis.tenure, &received)
            .await?;
        Ok(received)
    }

    /// Commits the trust documents that came with the service's answer to `operation`, which read
    /// its state in `tenure`.
    pub(super) async fn commit_licensing_trust(
        &self,
        operation: Operation,
        tenure: &LeaderTenure,
        received: &ReceivedLicenseDecision,
    ) -> Result<(), Report<LicensingOperationError>> {
        let committed = self.inner.consensus.observer().licensing_snapshot();
        let Some(committed) = committed.initialized else {
            return Err(Report::new(LicensingOperationError::Uninitialized));
        };
        if committed.record.trust != received.trust {
            self.inner
                .consensus
                .install_license_trust(received.trust.clone())
                .await
                .map_err(|error| self.unapplied_answer(operation, tenure, error))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::{CommandExecutionDisposition, CommandExecutionResult};
    use nervix_models::{ActivationKind, Timestamp, UserAccountId, UserName};
    use nervix_recovery::Discarded as _;

    use super::{super::tests::leading_service, *};
    use crate::application::{
        command_result::CommandDisposition, subscription::SessionSubscriptions,
        test_fixtures::test_execution_reference,
    };

    /// What every command of these tests was answered with by an earlier run.
    const RECORDED: &str = "recorded by an earlier run";

    fn operator() -> UserAccountId {
        UserAccountId::FIRST
    }

    fn operator_name() -> UserName {
        UserName::parse("operator").assured("the test user name follows its rule")
    }

    /// A command as it was read while it applied, whose outcome an earlier run recorded since.
    async fn ended_command(
        service: &SessionServiceImpl,
        effect: CommandExecutionEffect,
    ) -> CommandExecution {
        let request_digest = [7; 32];
        let at = clock::observe(service.inner.runtime.fault_injection());
        let applying = service
            .inner
            .consensus
            .admit_command_execution(
                CommandExecution::applying(
                    test_execution_reference(),
                    operator(),
                    None,
                    request_digest,
                    at,
                    effect,
                ),
                BTreeSet::new(),
                service.command_execution_policy().admission_at(at),
            )
            .await
            .assured("the fixture's leader admits the command");
        let result = CommandExecutionResult {
            disposition: CommandExecutionDisposition::Completed {
                already_existed: false,
            },
            message: RECORDED.to_owned(),
            diagnostics: Vec::new(),
            statements: Vec::new(),
            transaction: None,
            transaction_admission: None,
            backup: None,
            restore: None,
            drop_report: None,
            stop_report: None,
            memory_warnings: None,
        };
        service
            .inner
            .consensus
            .finish_command_execution(
                applying.reference.clone(),
                operator(),
                request_digest,
                at,
                result,
            )
            .await
            .assured("the fixture's leader records the command's outcome");
        applying
    }

    /// The effects of the three durable licensing commands, none of which the cluster could apply.
    fn licensing_effects(service: &SessionServiceImpl) -> [CommandExecutionEffect; 3] {
        let at = clock::observe(service.inner.runtime.fault_injection());
        let licensing = service.inner.consensus.observer().licensing_snapshot();
        let identity = licensing
            .initialized
            .assured("the fixture installed the licensing record")
            .identity;
        let binding = ActivationBinding {
            activation_id: Uuid::from_u128(1),
            kind: ActivationKind::Persistent,
            created_at: at,
            ephemeral_expires_at: None,
            license_key_id: "TESTABCD".to_owned(),
        };
        let decision = ReceivedLicenseDecision {
            bytes: String::new(),
            trust: Vec::new(),
            received_at: at,
            request_id: Uuid::from_u128(2),
        };
        [
            CommandExecutionEffect::RotateLicenseClusterKey {
                identity: Box::new(identity),
                outcome: None,
            },
            CommandExecutionEffect::ReleaseLicense {
                binding: Box::new(binding.clone()),
                outcome: None,
            },
            CommandExecutionEffect::ActivateLicense {
                binding: Box::new(binding),
                decision: Box::new(decision),
                outcome: None,
            },
        ]
    }

    #[nervix_primitives::test]
    async fn a_command_that_ended_meanwhile_is_answered_from_its_record_and_changes_nothing() {
        let (service, path) = leading_service().await;
        let before = service.inner.consensus.observer().licensing_snapshot();
        for effect in licensing_effects(&service) {
            let applying = ended_command(&service, effect).await;
            let mut subscriptions = SessionSubscriptions::for_user(operator(), operator_name());
            let answer = service
                .complete_persistent_command_request(applying, &mut subscriptions)
                .await;
            assert_eq!(
                answer.disposition,
                CommandDisposition::Completed {
                    already_existed: false
                }
            );
            assert_eq!(answer.message, RECORDED);
        }
        let after = service.inner.consensus.observer().licensing_snapshot();
        assert_eq!(after.initialized, before.initialized);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    #[nervix_primitives::test]
    async fn a_command_whose_record_was_reclaimed_meanwhile_is_answered_as_expired() {
        let (service, path) = leading_service().await;
        // Reclaiming fences every older reference, so all three are admitted before it.
        let mut applying = Vec::new();
        for effect in licensing_effects(&service) {
            applying.push(ended_command(&service, effect).await);
        }
        let latest = Timestamp::from_unix_nanos(i64::MAX);
        service
            .inner
            .consensus
            .reclaim_command_executions(latest, latest)
            .await
            .assured("the fixture's leader reclaims the ended commands");
        for execution in applying {
            let mut subscriptions = SessionSubscriptions::for_user(operator(), operator_name());
            let answer = service
                .complete_persistent_command_request(execution, &mut subscriptions)
                .await;
            assert_eq!(
                answer.disposition,
                CommandDisposition::ExecutionReferenceExpired
            );
        }
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }

    /// Another leader may end a command while this run waits for its turn, after its record was read.
    #[nervix_primitives::test]
    async fn a_run_whose_command_ended_while_it_waited_decides_nothing() {
        let (service, path) = leading_service().await;
        let before = service.inner.consensus.observer().licensing_snapshot();
        for effect in licensing_effects(&service) {
            let reference = ended_command(&service, effect.clone()).await.reference;
            let answer = match effect {
                CommandExecutionEffect::RotateLicenseClusterKey { identity, .. } => {
                    service
                        .rotate_license_cluster_key(&reference, *identity)
                        .await
                }
                CommandExecutionEffect::ReleaseLicense { binding, .. } => {
                    service.release_license(&reference, *binding).await
                }
                CommandExecutionEffect::ActivateLicense { decision, .. } => {
                    service
                        .apply_license_activation(&reference, decision.request_id)
                        .await
                }
                other => panic!("the fixture has no such command: {other:?}"),
            };
            assert!(
                matches!(answer.disposition, CommandDisposition::NotLeader(_)),
                "{answer:?}"
            );
        }
        let after = service.inner.consensus.observer().licensing_snapshot();
        assert_eq!(after.initialized, before.initialized);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
