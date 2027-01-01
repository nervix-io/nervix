//! The emitter units that read a relay on other nodes.
//!
//! Layer: data plane.
//! - **Owns.** Which units of each relay a remote emitter unit reads: every unit for a single-unit
//!   emitter, and exactly the units an instance serves.
//! - **Depends on.** The installed revision's emitter plans and unit placements, and a relay's list
//!   of readers on other nodes.
//! - **Must not know.** How remote batches are framed, admitted or acknowledged.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::emitter_execution_plan::EmitterInputUnits;

impl Runtime {
    /// Adds to `consumers` every emitter unit that another node runs, or that `revision` places
    /// nowhere now, as a reader of its input relays.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the typed revision supplies bounded iteration over its \
                                   installed emitter plans and their units")
    )]
    pub(super) fn add_emitter_remote_consumers(
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        consumers: &mut HashMap<RelayName, RemoteRuntimeConsumers>,
    ) {
        // A single-unit emitter reads every unit of its inputs; an instance reads only the relay
        // units it serves, on the node that runs it.
        for emitter in revision.emitters.emitters() {
            let identity = NodeRef::new(ModelKind::Emitter, ModelName::from(&emitter.name));
            let node = revision
                .nodes
                .get(&identity)
                .assured("the emitter plans were decided from this same schedule");
            if node.units.is_empty() {
                for input in &emitter.inputs {
                    consumers.entry(input.relay.clone()).or_default().add(
                        None,
                        &identity,
                        emitter.mode,
                        ReadUnits::Every,
                    );
                }
                continue;
            }
            for unit in node.units.keys().copied() {
                let target_node = node.unit_execution_node(unit);
                if target_node == Some(local_node_id) {
                    continue;
                }
                for input in &emitter.inputs {
                    let units = match emitter.input_units(unit, input) {
                        EmitterInputUnits::WholeRelay => ReadUnits::Every,
                        EmitterInputUnits::Units(units) => {
                            ReadUnits::Only(units.into_iter().collect())
                        }
                    };
                    consumers.entry(input.relay.clone()).or_default().add(
                        target_node,
                        &identity,
                        emitter.mode,
                        units,
                    );
                }
            }
        }
    }
}
