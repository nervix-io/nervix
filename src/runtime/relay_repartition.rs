//! Replacing a relay's boundary services when its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Deciding which installed relays a revision repartitions, ending this node's
//!   ownership of their units, building their services for the new unit set on the same fan-out with
//!   the same subscribers, installing them in the domain's routing and taking ownership of each unit
//!   of the new count this node owns.
//! - **Depends on.** The installed execution and its relay services, and the revision's activation
//!   plan.
//! - **Must not know.** Plexus text, transaction planning, consensus, or how keys move between
//!   units after the activation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a gated entity swap replaces a repartitioned relay's services once per \
                  activation"
    )
)]

use std::collections::BTreeSet;

use error_stack::ResultExt as _;
use meticulous::OptionExt as _;
use nervix_models::{ClusterNodeName, DomainName, ModelKind, ModelName, NodeRef, RelayName};
use nervix_primitives::sync::Arc;

use super::{
    ExecutionBuildError, ExecutionRevision, ExecutionStep, RelayBoundaryServices,
    RelayPartitioning, RelaySubscriptionDefinition, RelayUnitRef, ResolvedParametrization, Runtime,
    RuntimeError,
    entity_swap_restore::{EntitySwapJournal, RelayRepartitionSwap},
};
use crate::registry::NodePartitionTransition;

/// The partition transitions that the routing snapshot publishes with the relay units of
/// `revision`.
pub(super) fn relay_transitions(
    revision: &ExecutionRevision,
) -> super::HashMap<RelayName, NodePartitionTransition> {
    let mut transitions = super::HashMap::default();
    for node in revision.nodes.values() {
        if node.kind() != ModelKind::Relay {
            continue;
        }
        if let Some(transition) = &node.partition_transition {
            transitions.insert(RelayName::from(&node.identifier), transition.clone());
        }
    }
    transitions
}

impl RelayBoundaryServices {
    /// Whether `parametrization` divides this relay into other units than the ones these services
    /// serve.
    pub(super) fn is_repartitioned_by(&self, parametrization: &ResolvedParametrization) -> bool {
        self.partitioning != RelayPartitioning::of(Some(parametrization))
    }
}

impl Runtime {
    /// Gives every relay whose parametrizer's partition count `revision` changes new boundary
    /// services for the new count, and returns those relays. The swap's gate holds every producer
    /// and consumer of them; the swap replaces those entities next, and moves their registrations to
    /// the units of the new count.
    pub(super) async fn repartition_relays(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<BTreeSet<RelayName>, RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let execution_unavailable = || {
            error_stack::Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::RelayTransition,
            })
            .change_context(build())
        };
        let mut repartitioned = Vec::new();
        {
            // Without an installed execution no relay has services to replace; the swap's later
            // steps report what each of them could not find.
            let Some(execution) = self.inner.executions.get(domain) else {
                return Ok(BTreeSet::new());
            };
            for relay in revision.activation.relays.values() {
                let Some(services) = execution.relay_services.get(&relay.name) else {
                    continue;
                };
                if services.is_repartitioned_by(&relay.parametrization) {
                    repartitioned.push((relay.clone(), services.clone()));
                }
            }
        }
        let mut replaced = BTreeSet::new();
        for (relay, previous) in repartitioned {
            nervix_primitives::task::consume_budget().await;
            let step = journal.record(RelayRepartitionSwap::new(relay.name.clone()));
            let owners = {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(execution_unavailable());
                };
                execution.take_relay_unit_owners(&relay.name)
            };
            for owner in owners {
                journal.step(step).record_owner_stopped(owner.unit());
            }
            let node = revision
                .nodes
                .get(&NodeRef::new(
                    ModelKind::Relay,
                    ModelName::from(&relay.name),
                ))
                .assured("the domain plan contains exactly the scheduled relays");
            // The fan-out takes the definition of the new count; its subscribers keep reading,
            // since the relay's rows are the same under either count.
            journal.step(step).record_redefined();
            Box::pin(self.relay_boundary_fanout_with_capacity(
                domain,
                &relay.name,
                relay.capacity,
                RelaySubscriptionDefinition::new(
                    relay.schema.clone(),
                    relay.parametrization.clone(),
                ),
            ))
            .await;
            let partitioning = RelayPartitioning::of(Some(&relay.parametrization));
            let services = Arc::new(previous.repartitioned(partitioning));
            RelayBoundaryServices::adopt_deferred_owner_deliveries(&services);
            {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(execution_unavailable());
                };
                execution
                    .relay_services
                    .insert(relay.name.clone(), services.clone());
                execution
                    .relay_parametrizations
                    .insert(relay.name.clone(), relay.parametrization.clone());
            }
            let local_units = match local_node_id {
                Some(local) => node.units_executing_on(local),
                None => node.units.keys().copied().collect(),
            };
            for unit in local_units {
                nervix_primitives::task::consume_budget().await;
                if !services.declares_unit(unit) {
                    continue;
                }
                let owner = self
                    .own_relay_unit(domain, &relay.name, unit, &services)
                    .change_context_lazy(build)?;
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(execution_unavailable());
                };
                execution
                    .relay_unit_owners
                    .insert(RelayUnitRef::new(relay.name.clone(), unit), owner);
                journal.step(step).record_owner_started(unit);
            }
            replaced.insert(relay.name.clone());
        }
        Ok(replaced)
    }
}
