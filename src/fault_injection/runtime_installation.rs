//! Node-local runtime installation controls for public recovery scenarios.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Bounded installation refusals, installation, preparation, activation and readiness
//!   pauses, the pause of an installation between two of its domains, the background
//!   reconciliation hold that waits for a domain's stop, and the forced-recovery observation that
//!   releases a held initial installation.
//! - **Depends on.** The fault harness's shared seam registry, typed node and domain identities and
//!   pause points, the committed domain status, and governed atomic ordering.
//! - **Must not know.** Graph construction, schedules, connector drivers, or persisted runtime state.

use std::collections::BTreeMap;

use nervix_models::{ClusterNodeName, DomainName, DomainState, DomainStatus};
use nervix_primitives::sync::atomic::Ordering;

use super::{CommandPausePoint, FaultInjection};

/// Whether this node still owes a bounded construction refusal, or delivered them all.
#[derive(Debug, Clone, Copy)]
pub(super) enum RuntimeInstallationRefusals {
    Remaining(std::num::NonZeroUsize),
    Delivered,
}

impl RuntimeInstallationRefusals {
    fn is_delivered(&self) -> bool {
        matches!(self, Self::Delivered)
    }

    fn take_refusal(&mut self) -> bool {
        let Self::Remaining(remaining) = *self else {
            return false;
        };
        *self = match std::num::NonZeroUsize::new(remaining.get() - 1) {
            Some(remaining) => Self::Remaining(remaining),
            None => Self::Delivered,
        };
        true
    }
}

impl FaultInjection {
    /// Holds the next runtime installation the node begins, inside its installation sequence and
    /// before it synchronizes any domain lifecycle or schedule of the admitted revision.
    pub fn pause_runtime_installation_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::RuntimeInstallation(node_id));
    }

    /// Refuses exactly `count` installations on this node after linearizable startup admission.
    pub fn refuse_runtime_installations_on(
        &self,
        node_id: ClusterNodeName,
        count: std::num::NonZeroUsize,
    ) {
        self.inner
            .refused_runtime_installations
            .insert(node_id, RuntimeInstallationRefusals::Remaining(count));
    }

    pub fn runtime_installation_refusals_delivered(&self, node_id: &ClusterNodeName) -> bool {
        self.inner
            .refused_runtime_installations
            .get(node_id)
            .is_some_and(|refusals| refusals.is_delivered())
    }

    pub(crate) fn take_runtime_installation_refusal(&self, node_id: &ClusterNodeName) -> bool {
        let Some(mut refusals) = self.inner.refused_runtime_installations.get_mut(node_id) else {
            return false;
        };
        refusals.take_refusal()
    }

    pub async fn wait_for_runtime_installation_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::RuntimeInstallation(node_id.clone()))
            .await;
    }

    pub fn release_runtime_installation_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::RuntimeInstallation(node_id.clone()));
    }

    /// Holds the next runtime installation the node begins once it applied the first domain the
    /// revision changes, before it applies the next one. Whatever the node serves meanwhile, it
    /// serves while its installation holds only a part of the revision.
    pub fn pause_runtime_installation_after_a_domain_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::RuntimeInstallationDomain(node_id));
    }

    pub async fn wait_for_runtime_installation_domain_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::RuntimeInstallationDomain(
            node_id.clone(),
        ))
        .await;
    }

    pub fn release_runtime_installation_domain_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::RuntimeInstallationDomain(
            node_id.clone(),
        ));
    }

    pub(crate) async fn pause_runtime_installation_after_a_domain_if_armed(
        &self,
        node_id: &ClusterNodeName,
    ) {
        self.pause_command_if_armed(CommandPausePoint::RuntimeInstallationDomain(
            node_id.clone(),
        ))
        .await;
    }

    /// Resume a held initial installation only after forced recovery observes its missing
    /// schedule. The observation precedes release, so the fixture never races two scenario steps
    /// against the recovery budget.
    pub fn resume_installation_after_missing_recovery_schedule(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::ForcedRecoveryMissingSchedule(node_id));
    }

    pub async fn wait_for_missing_recovery_schedule(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::ForcedRecoveryMissingSchedule(
            node_id.clone(),
        ))
        .await;
    }

    pub(crate) fn missing_recovery_schedule_if_armed(&self, node_id: &ClusterNodeName) {
        let point = CommandPausePoint::ForcedRecoveryMissingSchedule(node_id.clone());
        let pause = match self.inner.command_pauses.get(&point) {
            Some(pause) => pause.value().clone(),
            None => return,
        };
        if pause.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        pause.reach();
        self.release_runtime_installation_pause(node_id);
        // Keep the one-shot observation until the scenario observes it or finishes cleanup.
    }

    /// Holds the background reconciliation of `node_id` before its next attempt once the committed
    /// state holds `domain` stopped, as a node slow to apply the end of a stop would. Every other
    /// application on that node, such as the one a request handler runs for another node, still
    /// applies the committed state.
    pub fn hold_background_reconciliation_once_stopped(
        &self,
        node_id: ClusterNodeName,
        domain: DomainName,
    ) {
        self.inner
            .background_reconciliation_holds
            .insert(node_id.clone(), domain);
        self.arm_command_pause(CommandPausePoint::BackgroundReconciliation(node_id));
    }

    pub async fn wait_for_background_reconciliation_hold(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::BackgroundReconciliation(
            node_id.clone(),
        ))
        .await;
    }

    pub fn release_background_reconciliation_hold(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::BackgroundReconciliation(
            node_id.clone(),
        ));
    }

    /// The domain whose stop the background reconciliation of `node_id` waits to see before it
    /// holds, while a scenario holds that reconciliation.
    pub(crate) fn background_reconciliation_hold(
        &self,
        node_id: &ClusterNodeName,
    ) -> Option<DomainName> {
        let domain = self.inner.background_reconciliation_holds.get(node_id)?;
        Some(domain.clone())
    }

    /// Holds the background reconciliation of `node_id` until the scenario releases it, and then
    /// forgets the hold, so the reconciliation's later attempts run unheld.
    pub(crate) async fn hold_background_reconciliation(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::BackgroundReconciliation(node_id.clone()))
            .await;
        self.inner.background_reconciliation_holds.remove(node_id);
    }

    /// Holds the next teardown of `domain` a node begins, a rebuild's or the one of its own stop,
    /// once it has taken the domain's execution out of the node, before it ends that execution's
    /// tasks, as a teardown slow to end them would. The installation or the stop that runs the
    /// teardown keeps waiting there until the test releases it, unless its caller drops it first.
    pub fn pause_domain_teardown(&self, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::DomainTeardown(domain));
    }

    pub async fn wait_for_domain_teardown_pause(&self, domain: &DomainName) {
        self.wait_for_command_pause(&CommandPausePoint::DomainTeardown(domain.clone()))
            .await;
    }

    pub fn release_domain_teardown_pause(&self, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::DomainTeardown(domain.clone()));
    }

    /// Holds the next teardown of `domain` that `node_id` begins, at the point
    /// [`Self::pause_domain_teardown`] holds any node's, so a test can act on the node it holds.
    pub fn pause_domain_teardown_on(&self, node_id: ClusterNodeName, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::NodeDomainTeardown {
            node: node_id,
            domain,
        });
    }

    pub async fn wait_for_domain_teardown_pause_on(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.wait_for_command_pause(&CommandPausePoint::NodeDomainTeardown {
            node: node_id.clone(),
            domain: domain.clone(),
        })
        .await;
    }

    pub fn release_domain_teardown_pause_on(&self, node_id: &ClusterNodeName, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::NodeDomainTeardown {
            node: node_id.clone(),
            domain: domain.clone(),
        });
    }

    pub(crate) async fn pause_domain_teardown_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.pause_command_if_armed(CommandPausePoint::DomainTeardown(domain.clone()))
            .await;
        self.pause_command_if_armed(CommandPausePoint::NodeDomainTeardown {
            node: node_id.clone(),
            domain: domain.clone(),
        })
        .await;
    }

    pub fn pause_runtime_preparation_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::RuntimePreparation(node_id));
    }

    pub async fn wait_for_runtime_preparation_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::RuntimePreparation(node_id.clone()))
            .await;
    }

    pub fn release_runtime_preparation_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::RuntimePreparation(node_id.clone()));
    }

    /// Holds this node before it starts the ingestors of the first runtime revision it applies that
    /// runs `domain`, as a node whose peers are slow to prepare that revision would wait: the node
    /// has installed the revision, so a pause the revision ends is over there, and it starts the
    /// revision's ingestors only once the scenario releases it.
    pub fn pause_runtime_activation_on(&self, node_id: ClusterNodeName, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::RuntimeActivation {
            node: node_id,
            domain,
        });
    }

    pub async fn wait_for_runtime_activation_pause(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.wait_for_command_pause(&CommandPausePoint::RuntimeActivation {
            node: node_id.clone(),
            domain: domain.clone(),
        })
        .await;
    }

    pub fn release_runtime_activation_pause(&self, node_id: &ClusterNodeName, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::RuntimeActivation {
            node: node_id.clone(),
            domain: domain.clone(),
        });
    }

    /// Holds the start of a revision's ingestors on this node while a scenario holds it for one of
    /// the revision's running domains.
    pub(crate) async fn pause_runtime_activation_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domains: &BTreeMap<DomainName, DomainState>,
    ) {
        for (domain, state) in domains {
            nervix_primitives::task::consume_budget().await;
            if let DomainStatus::Running = state.status {
                self.pause_command_if_armed(CommandPausePoint::RuntimeActivation {
                    node: node_id.clone(),
                    domain: domain.clone(),
                })
                .await;
            }
        }
    }

    /// Holds this node's readiness for the first runtime revision it applies that runs `domain`,
    /// as a node slow to become ready would: the node has prepared the revision and started its
    /// ingestors, and reports the revision ready only once the scenario releases it.
    pub fn pause_runtime_readiness_on(&self, node_id: ClusterNodeName, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::RuntimeReadiness {
            node: node_id,
            domain,
        });
    }

    pub async fn wait_for_runtime_readiness_pause(
        &self,
        node_id: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.wait_for_command_pause(&CommandPausePoint::RuntimeReadiness {
            node: node_id.clone(),
            domain: domain.clone(),
        })
        .await;
    }

    pub fn release_runtime_readiness_pause(&self, node_id: &ClusterNodeName, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::RuntimeReadiness {
            node: node_id.clone(),
            domain: domain.clone(),
        });
    }

    /// Holds the readiness of a revision this node applies while a scenario holds it for one of
    /// the revision's running domains.
    pub(crate) async fn pause_runtime_readiness_if_armed(
        &self,
        node_id: &ClusterNodeName,
        domains: &BTreeMap<DomainName, DomainState>,
    ) {
        for (domain, state) in domains {
            nervix_primitives::task::consume_budget().await;
            if let DomainStatus::Running = state.status {
                self.pause_command_if_armed(CommandPausePoint::RuntimeReadiness {
                    node: node_id.clone(),
                    domain: domain.clone(),
                })
                .await;
            }
        }
    }
}
