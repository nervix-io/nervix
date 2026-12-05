use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    DomainStatus, OperatorStopRequest, StopDomain, StopRequest, Timestamp, UserName,
};

use super::*;
use crate::{CommandExecution, CommandExecutionAdmissionPolicy, apply_consensus_command};

fn reference(literal: &str) -> CommandExecutionReference {
    CommandExecutionReference::parse(literal).assured("the literal is a valid reference")
}

fn domain() -> DomainName {
    DomainName::parse("orders").assured("the literal follows the name rule")
}

fn record(state: &mut StateMachineData, command: &str, effect: CommandExecutionEffect) {
    let execution = CommandExecution::applying(
        reference(command),
        UserName::parse("operator").assured("the literal follows the name rule"),
        None,
        [0; 32],
        Timestamp::from_unix_nanos(1),
        effect,
    );
    let policy = CommandExecutionAdmissionPolicy::at(
        Timestamp::from_unix_nanos(1),
        Duration::from_secs(60),
        16,
    );
    state.command_executions.insert_admitted(execution, &policy);
}

/// A domain whose stop holds the plain requests `requests`, each with its applying `STOP`.
fn stopping(requests: &[&str]) -> StateMachineData {
    let mut state = StateMachineData::default();
    let mut running = crate::tests::running_domain_state("orders");
    running.status = DomainStatus::Running;
    state.domains.insert(domain(), running);
    for request in requests {
        record(
            &mut state,
            request,
            CommandExecutionEffect::StopDomain {
                source: "STOP;".to_string(),
                stop: StopDomain::default(),
                start_version: 1,
                withdrawn: None,
            },
        );
        apply_consensus_command(
            &mut state,
            &ConsensusCommand::RequestDomainStop {
                domain_id: domain(),
                request: Box::new(StopRequest::Operator {
                    reference: reference(request),
                    request: OperatorStopRequest {
                        requested_at: Timestamp::from_unix_nanos(1),
                        limit: None,
                    },
                }),
                mutation: None,
            },
        );
    }
    state
}

fn resolve(
    state: &mut StateMachineData,
    command: &str,
    operation: &str,
    resolution: OperationResolution,
) -> (OperationResolutionOutcome, bool) {
    if state.command_executions.get(&reference(command)).is_none() {
        record(
            state,
            command,
            CommandExecutionEffect::ResolveOperation {
                operation: reference(operation),
                resolution,
                outcome: None,
            },
        );
    }
    let applied = apply_consensus_command(
        state,
        &ConsensusCommand::ResolveOperation {
            reference: reference(command),
        },
    );
    let outcome = state
        .command_executions
        .get(&reference(command))
        .verified("the command was recorded above")
        .operation_resolution()
        .verified("the entry records its outcome")
        .clone();
    (outcome, applied.domains_changed)
}

#[test]
fn a_cancel_withdraws_only_its_own_request_and_the_last_one_calls_the_stop_off() {
    let mut state = stopping(&["first", "second"]);
    let (outcome, changed) = resolve(&mut state, "c1", "first", OperationResolution::Cancel);
    assert!(changed);
    assert_eq!(
        outcome,
        OperationResolutionOutcome::StopCancelled {
            domain: domain(),
            remaining: vec![StopRequestId::Operator(reference("second"))],
        }
    );
    let withdrawn = state
        .command_executions
        .get(&reference("first"))
        .and_then(|stop| stop.stop_withdrawal().cloned());
    assert_eq!(
        withdrawn,
        Some(StopRequestWithdrawal::Command(reference("c1")))
    );
    let (outcome, _) = resolve(&mut state, "c2", "second", OperationResolution::Cancel);
    assert_eq!(
        outcome,
        OperationResolutionOutcome::StopCancelled {
            domain: domain(),
            remaining: Vec::new(),
        }
    );
    let current = state.domains.get(&domain()).verified("the domain exists");
    assert_eq!(current.status, DomainStatus::Running);
}

#[test]
fn an_enforce_ends_the_stop_and_a_repeated_entry_changes_nothing() {
    let mut state = stopping(&["first", "second"]);
    let (outcome, changed) = resolve(&mut state, "e1", "second", OperationResolution::Enforce);
    assert!(changed);
    assert!(matches!(
        outcome,
        OperationResolutionOutcome::StopEnforced { .. }
    ));
    let (again, changed) = resolve(&mut state, "e1", "second", OperationResolution::Enforce);
    assert_eq!(again, outcome, "the recorded outcome stands");
    assert!(!changed, "a repeated entry decides nothing again");
    let current = state.domains.get(&domain()).verified("the domain exists");
    let ending = current.stop_ending().verified("the stop ended");
    assert_eq!(
        ending.ending,
        StopEnding::Enforced {
            by: StopRequestId::Operator(reference("second"))
        }
    );
    assert_eq!(
        ending.resolved.len(),
        2,
        "the ending resolves every request"
    );
}

#[test]
fn an_id_that_does_not_wait_is_refused_and_changes_nothing() {
    let mut state = stopping(&["first"]);
    for (command, operation) in [("c1", "unknown"), ("c2", "c1")] {
        let (outcome, changed) =
            resolve(&mut state, command, operation, OperationResolution::Enforce);
        assert_eq!(outcome, OperationResolutionOutcome::NotWaiting);
        assert!(!changed);
    }
    resolve(&mut state, "e1", "first", OperationResolution::Enforce);
    let (outcome, changed) = resolve(&mut state, "c3", "first", OperationResolution::Cancel);
    assert_eq!(
        outcome,
        OperationResolutionOutcome::NotWaiting,
        "a stop that ended no longer waits"
    );
    assert!(!changed);
}

#[test]
fn a_clause_records_its_withdrawal_with_the_stop_it_withdrew() {
    let mut state = stopping(&["first"]);
    apply_consensus_command(
        &mut state,
        &ConsensusCommand::WithdrawDomainStopRequest {
            domain_id: domain(),
            reference: reference("first"),
        },
    );
    let withdrawn = state
        .command_executions
        .get(&reference("first"))
        .and_then(|stop| stop.stop_withdrawal().cloned());
    assert_eq!(withdrawn, Some(StopRequestWithdrawal::Clause));
}

#[test]
fn a_stopping_domains_refusal_names_every_waiting_request() {
    let state = stopping(&["first", "second"]);
    let refusal = crate::refuse_stopping_domain(&state, &domain())
        .expect_err("a stopping domain refuses another mutation");
    let text = refusal.current_context().to_string();
    assert!(text.starts_with("domain 'orders' is stopping"), "{text}");
    for request in ["first", "second"] {
        assert!(text.contains(&format!("CANCEL '{request}'")), "{text}");
        assert!(text.contains(&format!("ENFORCE '{request}'")), "{text}");
    }
}
