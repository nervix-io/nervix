//! Execute durable key rotation and notify the service of committed releases.
//!
//! Layer: control plane.
//! - **Owns.** Foreground operation results and leadership-scoped resumption of committed work.
//! - **Depends on.** Consensus operation proposals, bounded request transport and response decoding.
//! - **Must not know.** Private keys, policy arithmetic or storage representations.

use error_stack::{Report, ResultExt as _};
use nervix_consensus::{
    ActivationBinding, CommandExecutionEffect, LeaderTenure, LicensingMode, ReceivedLicenseDecision,
};
use nervix_execution::{CpuClass, MemoryClass};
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

/// The answer of an applied rotation.
const ROTATED: &str = "License cluster key rotated";

/// The answer of an applied release.
const RELEASED: &str = "License released; awaiting service confirmation";

impl SessionServiceImpl {
    /// The answer of the durable command `reference` once it is decided, which is `applied` when the
    /// cluster applied it, or nothing while it is still to be decided.
    ///
    /// A command asks after it has its basis. A predecessor may have decided it, and recorded its
    /// answer, in entries this node applied only while the command waited for the basis.
    async fn decided_answer(
        &self,
        reference: &CommandExecutionReference,
        applied: &str,
    ) -> Option<Result<CommandResult, Report<LicensingOperationError>>> {
        let execution = self
            .inner
            .consensus
            .current_command_execution(reference)
            .await;
        if let Some(answer) = Self::ended_answer(reference, execution.as_ref()) {
            return Some(Ok(answer));
        }
        let outcome = match execution?.effect()? {
            CommandExecutionEffect::RotateLicenseClusterKey { outcome, .. }
            | CommandExecutionEffect::ReleaseLicense { outcome, .. } => *outcome,
            _ => None,
        }?;
        Some(match outcome {
            nervix_consensus::LicensingCommandOutcome::Applied => {
                Ok(command_ok(applied.to_owned()))
            }
            nervix_consensus::LicensingCommandOutcome::Refused { code } => {
                Err(Report::new(CommittedLicensingRefusal { code })
                    .change_context(LicensingOperationError::Request))
            }
        })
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
        match self.commit_cluster_key_rotation(reference, identity).await {
            Ok(answer) => answer,
            Err(error) => self.licensing_failure_response("", &error).await,
        }
    }

    async fn commit_cluster_key_rotation(
        &self,
        reference: &CommandExecutionReference,
        identity: nervix_consensus::ClusterIdentity,
    ) -> Result<CommandResult, Report<LicensingOperationError>> {
        let _turn = self.inner.licensing_requests.foreground().await;
        let basis = self.operation_basis().await?;
        if let Some(decided) = self.decided_answer(reference, ROTATED).await {
            return decided;
        }
        let request_id = activation_request_id(reference)?;
        if let Some(rotation) = &basis.state.rotation
            && rotation.request_id != request_id
        {
            self.finish_cluster_key_rotation().await?;
        }
        // A release commits without the request turn. Starting the rotation in the order a release's
        // commit takes keeps a release from committing beside a rotation it did not finish first.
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
        if let Some(decided) = self.decided_answer(reference, ROTATED).await {
            return decided;
        }
        self.finish_cluster_key_rotation().await?;
        match self.decided_answer(reference, ROTATED).await {
            Some(decided) => decided,
            None => Ok(command_ok(ROTATED.to_owned())),
        }
    }

    pub(in crate::application) async fn release_license(
        &self,
        reference: &CommandExecutionReference,
        binding: ActivationBinding,
    ) -> CommandResult {
        match self.commit_license_release(reference, binding).await {
            Ok(answer) => answer,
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
    ) -> Result<CommandResult, Report<LicensingOperationError>> {
        // A node that has not caught up yet waits here, before it takes the order.
        self.operation_basis().await?;
        let request_id = activation_request_id(reference)?;
        let order = self.inner.licensing_requests.activation_commit().await;
        let basis = self.operation_basis().await?;
        if let Some(decided) = self.decided_answer(reference, RELEASED).await {
            return decided;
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
        if let Some(decided) = self.decided_answer(reference, RELEASED).await {
            return decided;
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
    ) -> Result<CommandResult, Report<LicensingOperationError>> {
        self.inner
            .consensus
            .release_license(
                binding,
                reference.clone(),
                request_id,
                clock::observe(self.inner.runtime.fault_injection()),
            )
            .await
            .map_err(|error| self.unwritten(tenure, error))?;
        Ok(command_ok(RELEASED.to_owned()))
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
            .reserve(
                MemoryClass::Management,
                executor.limits().management_event_bytes.as_u64(),
            )
            .await
            .change_context(LicensingOperationError::Admission)?;
        let received = executor
            .run_cpu(
                CpuClass::Control,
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

    use meticulous::ResultExt as _;
    use nervix_consensus::{CommandExecution, CommandExecutionDisposition, CommandExecutionResult};
    use nervix_models::{ActivationKind, UserName};
    use nervix_recovery::Discarded as _;

    use super::{super::tests::leading_service, *};
    use crate::application::{
        command_result::CommandDisposition, test_fixtures::test_execution_reference,
    };

    /// What every command of these tests was answered with before.
    const RECORDED: &str = "recorded by an earlier run";

    /// A command admitted with `effect`, whose outcome an earlier run recorded.
    async fn ended_command(
        service: &SessionServiceImpl,
        effect: CommandExecutionEffect,
    ) -> CommandExecutionReference {
        let reference = test_execution_reference();
        let owner = UserName::parse("operator").assured("the test user name follows its rule");
        let request_digest = [7; 32];
        let at = clock::observe(service.inner.runtime.fault_injection());
        let execution = CommandExecution::applying(
            reference.clone(),
            owner.clone(),
            None,
            request_digest,
            at,
            effect,
        );
        service
            .inner
            .consensus
            .admit_command_execution(
                execution,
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
        };
        service
            .inner
            .consensus
            .finish_command_execution(reference.clone(), owner, request_digest, at, result)
            .await
            .assured("the fixture's leader records the command's outcome");
        reference
    }

    #[nervix_primitives::test]
    async fn a_command_that_ended_already_is_answered_from_its_record_and_changes_nothing() {
        let (service, path) = leading_service().await;
        let before = service
            .operation_basis()
            .await
            .assured("the fixture's only node leads and caught up")
            .state;

        let rotation = ended_command(
            &service,
            CommandExecutionEffect::RotateLicenseClusterKey {
                identity: Box::new(before.identity.clone()),
                outcome: None,
            },
        )
        .await;
        let rotated = service
            .rotate_license_cluster_key(&rotation, before.identity.clone())
            .await;

        let at = clock::observe(service.inner.runtime.fault_injection());
        let binding = ActivationBinding {
            activation_id: Uuid::from_u128(1),
            kind: ActivationKind::Persistent,
            created_at: at,
            ephemeral_expires_at: None,
            license_key_id: "TESTABCD".to_owned(),
        };
        let release = ended_command(
            &service,
            CommandExecutionEffect::ReleaseLicense {
                binding: Box::new(binding.clone()),
                outcome: None,
            },
        )
        .await;
        let released = service.release_license(&release, binding.clone()).await;

        let decision = ReceivedLicenseDecision {
            bytes: String::new(),
            trust: Vec::new(),
            received_at: at,
            request_id: Uuid::from_u128(2),
        };
        let activation = ended_command(
            &service,
            CommandExecutionEffect::ActivateLicense {
                binding: Box::new(binding.clone()),
                decision: Box::new(decision.clone()),
            },
        )
        .await;
        let activated = service
            .apply_license_activation(&activation, binding, decision)
            .await;

        for answer in [rotated, released, activated] {
            assert_eq!(
                answer.disposition,
                CommandDisposition::Completed {
                    already_existed: false
                }
            );
            assert_eq!(answer.message, RECORDED);
        }
        let after = service
            .operation_basis()
            .await
            .assured("the fixture's only node leads and caught up")
            .state;
        assert_eq!(after, before);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}
