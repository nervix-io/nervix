//! What a published revision announces beyond the changes its commands report.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The announcements derived by comparing a published revision with the one it
//!   replaces: domain mutation leases, command executions, the inputs of restore staging retention
//!   and the committed inputs of cluster membership and parameter publication.
//! - **Depends on.** The structural sharing of the persistent record maps.
//! - **Must not know.** Waiters, maintenance or how a command mutates the state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use crate::{StateMachineData, restore::DomainRestoreInstallation};

/// The announcements one publication derives from the revision it replaces. Each compares tree
/// roots or a small record, never a whole map, so deriving them costs the same at any size. A
/// mutation that leaves equal contents may still announce; that costs a waiter one extra look.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DerivedChanges {
    /// The set of domain mutation leases changed.
    pub(crate) domain_mutations: bool,
    /// A command execution was admitted, advanced, finished, expired or reclaimed.
    pub(crate) command_executions: bool,
    /// What restore staging retention reads changed: an installation, or whether an installing
    /// restore's execution still applies.
    pub(crate) restore_retention: bool,
    /// The committed cluster parameters changed.
    pub(crate) cluster_parameters: bool,
    /// The first cluster identity appeared or an admission fence changed.
    pub(crate) membership: bool,
}

impl StateMachineData {
    pub(crate) fn derived_changes_since(&self, preceding: &Self) -> DerivedChanges {
        let domain_mutations = !self
            .domain_mutations
            .shares_entries(&preceding.domain_mutations);
        let command_executions = !self
            .command_executions
            .shares_entries(&preceding.command_executions);
        let installations = !self
            .domain_restore_installations
            .shares_entries(&preceding.domain_restore_installations);
        let restore_retention =
            installations || (command_executions && self.installing_restores_changed(preceding));
        DerivedChanges {
            domain_mutations,
            command_executions,
            restore_retention,
            cluster_parameters: self.parameters != preceding.parameters,
            membership: self.cluster_identity.is_some() != preceding.cluster_identity.is_some()
                || !self
                    .node_admission_fences
                    .shares_entries(&preceding.node_admission_fences),
        }
    }

    /// Whether the execution of an installing restore started or stopped applying between the two
    /// revisions. Installations are few: at most one per domain under restore.
    fn installing_restores_changed(&self, preceding: &Self) -> bool {
        self.domain_restore_installations
            .values()
            .any(|installation| match installation {
                DomainRestoreInstallation::Installing(authority) => {
                    self.command_executions
                        .applies_restore(&authority.execution)
                        != preceding
                            .command_executions
                            .applies_restore(&authority.execution)
                }
                DomainRestoreInstallation::Pending { .. } => false,
            })
    }
}
