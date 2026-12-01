//! The one committed decision that calls a waiting operation off or forces it through by hand.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Finding the waiting operation an id names, withdrawing or ending it, and recording
//!   the decision with the command that asked for it, all in one applied entry.
//! - **Depends on.** The replicated domain and command execution records and the operation
//!   vocabulary.
//! - **Must not know.** How an operation drains, what its teardown cuts, or how an answer reads.
//!
//! A cancel, an enforce and the operation's own completion are ordered by the log, so each waiting
//! request ends exactly once: whichever entry is applied first ends it, and a later command finds
//! it no longer waiting. The outcome stays with the command that asked, so a leader that resumes
//! that command answers with the recorded decision and never decides again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the replicated resolution of waiting operations"
    )
)]

use nervix_models::{
    CommandExecutionReference, DomainName, OperationResolution, StopEnding, StopRequestId,
    StopWithdrawal, WaitingOperation,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    AppliedConsensusCommand, CommandExecutionEffect, CommandExecutionState, ConsensusCommand,
    ConsensusError, Observer, Proposer, StateMachineChanges, StateMachineData,
};

/// What a `CANCEL '<id>'` or `ENFORCE '<id>'` did, as the entry that decided it recorded it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OperationResolutionOutcome {
    /// The stop request was withdrawn. The stop goes on for the requests that remain; without any
    /// it is called off and the domain runs on.
    StopCancelled {
        domain: DomainName,
        remaining: Vec<StopRequestId>,
    },
    /// The stop was ended by force. The domain was at `start_version`, so a resumed command tells
    /// the stop it enforced from a later one.
    StopEnforced {
        domain: DomainName,
        start_version: u64,
    },
    /// No operation with this id was waiting.
    NotWaiting,
}

/// How an operator's stop request left its stop before the stop ended.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum StopRequestWithdrawal {
    /// The request's own `CANCEL AFTER` acted.
    Clause,
    /// A `CANCEL '<id>'` withdrew it, under this execution reference.
    Command(CommandExecutionReference),
}

impl StateMachineData {
    /// The domain whose stop holds `operation`.
    fn stopping_domain_of(&self, operation: &CommandExecutionReference) -> Option<DomainName> {
        let id = StopRequestId::Operator(operation.clone());
        for (domain, state) in self.domains.iter() {
            if state.stopping().is_some_and(|stopping| stopping.holds(&id)) {
                return Some(domain.clone());
            }
        }
        None
    }

    /// Records with the `STOP` requested under `request` that its request was withdrawn, so a
    /// leader that resumes the statement never requests the stop again. A withdrawal already
    /// recorded is kept.
    pub(crate) fn record_stop_withdrawal(
        &mut self,
        request: &CommandExecutionReference,
        withdrawal: StopRequestWithdrawal,
    ) {
        let Some(mut execution) = self.command_executions.get(request).cloned() else {
            return;
        };
        let CommandExecutionState::Applying { effect, .. } = &mut execution.state else {
            return;
        };
        let CommandExecutionEffect::StopDomain { withdrawn, .. } = effect.as_mut() else {
            return;
        };
        if withdrawn.is_none() {
            *withdrawn = Some(withdrawal);
            self.command_executions.replace(execution);
        }
    }

    fn resolve_operation(
        &mut self,
        command: &CommandExecutionReference,
        operation: &CommandExecutionReference,
        resolution: OperationResolution,
    ) -> OperationResolutionOutcome {
        let Some(domain) = self.stopping_domain_of(operation) else {
            return OperationResolutionOutcome::NotWaiting;
        };
        let Some(state) = self.domains.get_mut(&domain) else {
            return OperationResolutionOutcome::NotWaiting;
        };
        match resolution {
            OperationResolution::Cancel => {
                let withdrawal = state.withdraw_stop_request(operation);
                if withdrawal == StopWithdrawal::NotHeld {
                    return OperationResolutionOutcome::NotWaiting;
                }
                let remaining = match state.stopping() {
                    Some(stopping) => stopping.request_ids(),
                    None => Vec::new(),
                };
                self.record_stop_withdrawal(
                    operation,
                    StopRequestWithdrawal::Command(command.clone()),
                );
                OperationResolutionOutcome::StopCancelled { domain, remaining }
            }
            OperationResolution::Enforce => {
                let start_version = state.start_version;
                state.end_stop(StopEnding::Enforced {
                    by: StopRequestId::Operator(operation.clone()),
                });
                self.release_stopped_domain_clock(&domain);
                OperationResolutionOutcome::StopEnforced {
                    domain,
                    start_version,
                }
            }
        }
    }
}

/// Applies the resolution the command executing under `reference` asked for, once: a repeated
/// entry, and one for a command that is not applying one, changes nothing.
pub(super) fn apply_operation_resolution(
    state: &mut StateMachineData,
    reference: &CommandExecutionReference,
) -> AppliedConsensusCommand {
    let unchanged = AppliedConsensusCommand::applied(StateMachineChanges::default());
    let Some(execution) = state.command_executions.get(reference) else {
        return unchanged;
    };
    let Some(CommandExecutionEffect::ResolveOperation {
        operation,
        resolution,
        outcome: None,
    }) = execution.effect()
    else {
        return unchanged;
    };
    let operation = operation.clone();
    let resolution = *resolution;
    let decided = state.resolve_operation(reference, &operation, resolution);
    let changes = StateMachineChanges {
        domains_changed: decided != OperationResolutionOutcome::NotWaiting,
        ..StateMachineChanges::default()
    };
    let Some(mut execution) = state.command_executions.get(reference).cloned() else {
        return AppliedConsensusCommand::applied(changes);
    };
    if let CommandExecutionState::Applying { effect, .. } = &mut execution.state
        && let CommandExecutionEffect::ResolveOperation { outcome, .. } = effect.as_mut()
    {
        *outcome = Some(decided);
        state.command_executions.replace(execution);
    }
    AppliedConsensusCommand::applied(changes)
}

impl Observer {
    /// Every operation of the cluster that waits, by domain, as this node has applied them.
    pub fn waiting_operations(&self) -> Vec<WaitingOperation> {
        let state = self.inner.store.inner.state();
        let mut waiting = Vec::new();
        for domain in state.domains.values() {
            waiting.extend(domain.waiting_operations());
        }
        waiting
    }

    /// The operation requested under `reference`, while it waits.
    pub fn waiting_operation(
        &self,
        reference: &CommandExecutionReference,
    ) -> Option<WaitingOperation> {
        let state = self.inner.store.inner.state();
        for domain in state.domains.values() {
            for operation in domain.waiting_operations() {
                if operation.id.as_ref() == Some(reference) {
                    return Some(operation);
                }
            }
        }
        None
    }
}

impl Proposer {
    /// Decides the resolution the command executing under `reference` asked for. Its outcome is
    /// then in the command's own record.
    pub async fn resolve_operation(
        &self,
        reference: CommandExecutionReference,
    ) -> error_stack::Result<(), ConsensusError> {
        let response = self
            .inner
            .client_write(ConsensusCommand::ResolveOperation { reference })
            .await?;
        Self::applied_response(response.data)
    }
}

#[cfg(test)]
#[path = "operation_resolution/tests.rs"]
mod tests;
