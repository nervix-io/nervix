//! Remote and unplaced relay consumer calculation for an [`ExecutionRevision`].
//!
//! Layer: data plane.
//!
//! - **Owns.** Computing which remote cluster nodes and unplaced consumer units receive records
//!   from relays executing on the local node for a given [`ExecutionRevision`].
//! - **Depends on.** [`ExecutionRevision`], local node identity, and remote consumer builders in
//!   [`super`].
//! - **Must not know.** Relay wire encoding, admission retries, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

impl Runtime {
    /// The graph nodes that read each relay on other cluster nodes, as `revision` places them.
    ///
    /// They are planned for every relay, whether this node owns a unit of it or not: the parts of a
    /// unit that left this node still hand their batches to the unit's readers.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn remote_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, RemoteRuntimeConsumers> {
        let mut consumers = HashMap::<RelayName, RemoteRuntimeConsumers>::new();
        // Edge nodes read every unit of a relay; a processor unit reads its matching one.
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            if node.units.is_empty() {
                for relay in &spec.spec.input_relays {
                    consumers.entry(relay.clone()).or_default().add(
                        None,
                        &identity,
                        spec.spec.mode,
                        ReadUnits::Every,
                    );
                }
                continue;
            }
            for unit in node.units.keys().copied() {
                // A unit retained from the previous partition count takes no new input.
                if node.is_holding_unit(unit) {
                    continue;
                }
                let target_node = node.unit_execution_node(unit);
                if target_node == Some(local_node_id) {
                    continue;
                }
                for relay in &spec.spec.input_relays {
                    consumers.entry(relay.clone()).or_default().add(
                        target_node,
                        &identity,
                        spec.spec.mode,
                        ReadUnits::one(unit),
                    );
                }
            }
        }
        Self::add_emitter_remote_consumers(revision, local_node_id, &mut consumers);
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            let target_node = node.execution_node();
            if target_node == Some(local_node_id) {
                continue;
            }
            for input in &plan.inputs {
                consumers.entry(input.relay.clone()).or_default().add(
                    target_node,
                    &identity,
                    plan.mode,
                    ReadUnits::Every,
                );
            }
        }
        consumers
    }
}
