//! Derived announcement tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that a publication announces exactly the changes its revision made to
//!   command executions, restore staging retention, cluster parameters and membership.
//! - **Depends on.** The production state machine, its commands and the derivation.
//! - **Must not know.** Waiters, maintenance or storage.

use std::{collections::BTreeSet, num::NonZeroU64, time::Duration};

use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, ClusterParameterRecord, ClusterParameterValues,
    CommandExecutionReference, DomainName, Timestamp, UserName,
};

use crate::{
    CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionEffect, ConsensusCommand,
    ConsensusResponse, StateMachineData, announcements::DerivedChanges, apply_consensus_command,
    restore::DomainRestoreInstallation,
};

fn reference() -> CommandExecutionReference {
    CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
        .assured("the fixture reference is a UUIDv7")
}

fn admit_execution(state: &mut StateMachineData) {
    let owner =
        UserName::parse("app_user").assured("the fixture owner is an identifier-shaped literal");
    let policy = CommandExecutionAdmissionPolicy::at(
        Timestamp::from_unix_nanos(1_700_000_010_000_000_000),
        Duration::from_secs(60),
        8,
    );
    let execution = CommandExecution::applying(
        reference(),
        owner,
        None,
        [1; 32],
        Timestamp::from_unix_nanos(1),
        CommandExecutionEffect::Transaction {
            transaction_id: "internal-attempt".to_string(),
            source: "STOP".to_string(),
            statement: Box::new(nervix_models::Statement::StopDomain(
                nervix_models::StopDomain::default(),
            )),
        },
    );
    let result = apply_consensus_command(
        state,
        &ConsensusCommand::AdmitCommandExecution {
            execution: Box::new(execution),
            mutation_domains: BTreeSet::new(),
            policy,
        },
    );
    assert_eq!(result.response, ConsensusResponse::Applied);
}

#[test]
fn a_revision_that_changed_nothing_announces_nothing() {
    let mut preceding = StateMachineData::default();
    admit_execution(&mut preceding);
    let state = preceding.clone();

    assert_eq!(
        state.derived_changes_since(&preceding),
        DerivedChanges::default()
    );
}

#[test]
fn an_admitted_command_execution_announces_only_command_executions() {
    let preceding = StateMachineData::default();
    let mut state = preceding.clone();
    admit_execution(&mut state);

    assert_eq!(
        state.derived_changes_since(&preceding),
        DerivedChanges {
            command_executions: true,
            ..DerivedChanges::default()
        }
    );
}

#[test]
fn a_parameter_change_announces_only_the_parameters() {
    let preceding = StateMachineData::default();
    let mut state = preceding.clone();
    state.parameters = Some(ClusterParameterRecord {
        revision: NonZeroU64::MIN,
        values: ClusterParameterValues::default(),
    });

    assert_eq!(
        state.derived_changes_since(&preceding),
        DerivedChanges {
            cluster_parameters: true,
            ..DerivedChanges::default()
        }
    );
}

#[test]
fn an_admission_fence_change_announces_only_membership() {
    let preceding = StateMachineData::default();
    let mut state = preceding.clone();
    let node = ClusterNodeName::parse("newcomer").assured("the fixture is a valid node name");
    state
        .node_admission_fences
        .insert(node, ClusterNodeIncarnation::new(1));
    assert_eq!(
        state.derived_changes_since(&preceding),
        DerivedChanges {
            membership: true,
            ..DerivedChanges::default()
        }
    );
}

#[test]
fn an_installation_change_announces_restore_retention() {
    let preceding = StateMachineData::default();
    let mut state = preceding.clone();
    let domain =
        DomainName::parse("restored").assured("the fixture domain is an identifier-shaped literal");
    state.domain_restore_installations.insert(
        domain,
        DomainRestoreInstallation::Pending {
            execution: reference(),
        },
    );

    assert_eq!(
        state.derived_changes_since(&preceding),
        DerivedChanges {
            restore_retention: true,
            ..DerivedChanges::default()
        }
    );
}
