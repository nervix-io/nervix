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
    pub(in crate::runtime) fn remote_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, Vec<RemoteRuntimeConsumer>> {
        Self::remote_runtime_consumers_leaving_out(revision, local_node_id, &HashSet::default())
    }

    /// The remote consumers the relays this node owns route to under `revision`, leaving out the
    /// consumers `left_out` names: what those relays route to once a drop destroyed them, before
    /// anything else of the revision that drops them is installed.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn remote_runtime_consumers_leaving_out(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        left_out: &HashSet<NodeRef>,
    ) -> HashMap<RelayName, Vec<RemoteRuntimeConsumer>> {
        let mut consumers = HashMap::<RelayName, Vec<RemoteRuntimeConsumer>>::new();
        // Common consumers read every unit; a partitioned processor reads its matching unit.
        let owned_relays = revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Relay)
            .filter(|node| !node.units_executing_on(local_node_id).is_empty())
            .map(|node| RelayName::from(&node.identifier))
            .collect::<HashSet<_>>();
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            if left_out.contains(&identity) {
                continue;
            }
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            for unit in node.units.keys().copied() {
                // A retained unit from the previous partition count takes no new input. A
                // retained Single unit in particular must not become a whole-relay destination
                // for batches addressed to the current partition units.
                if node.is_holding_unit(unit) {
                    continue;
                }
                let Some(target_node) = node.unit_execution_node(unit) else {
                    continue;
                };
                for relay in &spec.spec.input_relays {
                    if !owned_relays.contains(relay) || target_node == local_node_id {
                        continue;
                    }
                    push_remote_scoped_runtime_consumer(
                        consumers.entry(relay.clone()).or_default(),
                        target_node,
                        relay,
                        spec.spec.mode,
                        (unit != Unit::SINGLE).then_some(unit),
                    );
                }
            }
        }
        Self::push_emitter_remote_consumers(
            revision,
            local_node_id,
            &owned_relays,
            left_out,
            &mut consumers,
        );
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            if left_out.contains(&identity) {
                continue;
            }
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            let Some(target_node) = node.execution_node() else {
                continue;
            };
            if node.executes_on(local_node_id) {
                continue;
            }
            for input in &plan.inputs {
                if !owned_relays.contains(&input.relay) {
                    continue;
                }
                push_remote_runtime_consumer(
                    consumers.entry(input.relay.clone()).or_default(),
                    target_node,
                    &input.relay,
                    plan.mode,
                );
            }
        }
        consumers
    }

    /// The relay units of the relays this node owns under `revision` that have an active consumer
    /// (processor, emitter or reingestor) assigned to no cluster node.
    pub(in crate::runtime) fn unplaced_runtime_consumers_for_revision(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> HashMap<RelayName, UnplacedRuntimeConsumers> {
        Self::unplaced_runtime_consumers_leaving_out(revision, local_node_id, &HashSet::default())
    }

    /// The relay units of the relays this node owns under `revision` that have an active consumer
    /// (processor, emitter or reingestor) assigned to no cluster node, leaving out the consumers
    /// `left_out` names.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed processor, emitter and entrypoint plans")
    )]
    pub(in crate::runtime) fn unplaced_runtime_consumers_leaving_out(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        left_out: &HashSet<NodeRef>,
    ) -> HashMap<RelayName, UnplacedRuntimeConsumers> {
        let mut unplaced = HashMap::<RelayName, UnplacedRuntimeConsumers>::new();
        let owned_relays = revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Relay)
            .filter(|node| !node.units_executing_on(local_node_id).is_empty())
            .map(|node| RelayName::from(&node.identifier))
            .collect::<HashSet<_>>();
        for spec in &revision.processors.processors {
            let identity = NodeRef::new(spec.spec.kind, spec.spec.processor.clone());
            if left_out.contains(&identity) {
                continue;
            }
            let Some(node) = revision.nodes.get(&identity) else {
                continue;
            };
            if node.units.is_empty() {
                for relay in &spec.spec.input_relays {
                    if owned_relays.contains(relay) {
                        unplaced.entry(relay.clone()).or_default().record(None);
                    }
                }
                continue;
            }
            for unit in node.units.keys().copied() {
                // A retained holding unit from a previous partition count takes no new input.
                if node.is_holding_unit(unit) || node.unit_execution_node(unit).is_some() {
                    continue;
                }
                for relay in &spec.spec.input_relays {
                    if !owned_relays.contains(relay) {
                        continue;
                    }
                    unplaced
                        .entry(relay.clone())
                        .or_default()
                        .record((unit != Unit::SINGLE).then_some(unit));
                }
            }
        }
        Self::push_emitter_unplaced_consumers(revision, &owned_relays, left_out, &mut unplaced);
        for plan in revision.entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            if left_out.contains(&identity) {
                continue;
            }
            let node = revision
                .nodes
                .get(&identity)
                .assured("every caller passes the entrypoint plans decided from this schedule");
            if node.execution_node().is_some() {
                continue;
            }
            for input in &plan.inputs {
                if owned_relays.contains(&input.relay) {
                    unplaced
                        .entry(input.relay.clone())
                        .or_default()
                        .record(None);
                }
            }
        }
        unplaced
    }
}
