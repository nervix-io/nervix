//! What a published revision announces beyond the changes its commands report.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The announcements derived by comparing a published revision with the one it
//!   replaces: command executions, the inputs of restore staging retention and cluster parameters.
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
    /// A command execution was admitted, advanced, finished, expired or reclaimed.
    pub(crate) command_executions: bool,
    /// What restore staging retention reads changed: an installation, or whether an installing
    /// restore's execution still applies.
    pub(crate) restore_retention: bool,
    /// The committed cluster parameters changed.
    pub(crate) cluster_parameters: bool,
}

impl StateMachineData {
    pub(crate) fn derived_changes_since(&self, preceding: &Self) -> DerivedChanges {
        let command_executions = !self
            .command_executions
            .shares_entries_with(&preceding.command_executions);
        let installations = !self
            .domain_restore_installations
            .shares_entries_with(&preceding.domain_restore_installations);
        let restore_retention =
            installations || (command_executions && self.installing_restores_changed(preceding));
        DerivedChanges {
            command_executions,
            restore_retention,
            cluster_parameters: self.parameters != preceding.parameters,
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
