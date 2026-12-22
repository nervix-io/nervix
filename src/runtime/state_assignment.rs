//! Entity state identity and checkpoint assignment publication.
//!
//! Layer: data plane.
//! - **Owns.** One immutable identity and its checkpoint execution and replica boundaries.
//! - **Depends on.** State identity vocabulary and the primitive publication boundary.
//! - **Must not know.** Guest execution, persistence, transactions or replica progress.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{CheckpointLineage, ClusterNodeName};
use nervix_primitives::{publication::ArcSwapOption, sync::Arc};

use super::{RuntimeStatePlacement, ScheduledStateIdentity};

/// The identity and checkpoint owners committed for one entity, published together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ScheduledStateAssignment {
    pub(in crate::runtime) identity: ScheduledStateIdentity,
    pub(in crate::runtime) checkpoint_owners: Option<CheckpointOwners>,
    /// The committed history in which the primary publishes periodic checkpoints.
    pub(in crate::runtime) checkpoint_lineage: CheckpointLineage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct CheckpointOwners {
    pub(in crate::runtime) primary: Option<ClusterNodeName>,
    pub(in crate::runtime) executors: BTreeSet<ClusterNodeName>,
    pub(in crate::runtime) replicas: BTreeSet<ClusterNodeName>,
}

pub(in crate::runtime) type SharedStateAssignment = Arc<ArcSwapOption<ScheduledStateAssignment>>;

impl ScheduledStateAssignment {
    pub(in crate::runtime) fn names(&self, placement: &RuntimeStatePlacement) -> bool {
        let branch = placement
            .branch_key
            .as_ref()
            .map(|branch| branch.fingerprint());
        self.identity.names(placement.state, branch.as_ref())
    }

    /// The replicas this assignment gives `placement` while it names the placement and makes
    /// `local` the placement's owner: its primary, or one of its executors when it names no primary.
    pub(in crate::runtime) fn owned_replicas(
        &self,
        placement: &RuntimeStatePlacement,
        local: &ClusterNodeName,
    ) -> Option<&BTreeSet<ClusterNodeName>> {
        if !self.names(placement) {
            return None;
        }
        let owners = self.checkpoint_owners.as_ref()?;
        match owners.primary.as_ref() {
            Some(primary) if primary != local => return None,
            None if !owners.executors.contains(local) => return None,
            _ => {}
        }
        Some(&owners.replicas)
    }

    pub(in crate::runtime) fn assigned_to(&self, local: &ClusterNodeName) -> bool {
        let Some(owners) = self.checkpoint_owners.as_ref() else {
            return false;
        };
        owners.executors.contains(local) || owners.replicas.contains(local)
    }

    pub(in crate::runtime) fn replicates_from(
        &self,
        local: &ClusterNodeName,
        source: &ClusterNodeName,
    ) -> bool {
        let Some(owners) = self.checkpoint_owners.as_ref() else {
            return false;
        };
        owners.primary.as_ref() == Some(source) && owners.replicas.contains(local)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{SchemaFingerprint, WasmStateGeneration, WasmStateGenerations};

    use super::*;
    use crate::runtime::{state_replication::StateReplicationError, *};

    /// An assignment of a deduplicator's state of `schema`, whose checkpoints `primary` owns, or,
    /// without one, both of its executors `node-1` and `node-2`, and `node-3` replicates.
    fn deduplicator_assignment(
        schema: SchemaFingerprint,
        primary: Option<ClusterNodeName>,
    ) -> ScheduledStateAssignment {
        ScheduledStateAssignment {
            checkpoint_lineage: CheckpointLineage::new(1),
            identity: ScheduledStateIdentity {
                inferencer_model: None,
                schema_fingerprint: schema,
                wasm_state_generations: None,
            },
            checkpoint_owners: Some(CheckpointOwners {
                primary,
                executors: BTreeSet::from([named("node-1"), named("node-2")]),
                replicas: BTreeSet::from([named("node-3")]),
            }),
        }
    }

    /// An assignment gives the replicas of a placement it names to the placement's owner alone:
    /// its primary, or any of its executors while it names no primary.
    #[test]
    fn an_assignment_gives_the_replicas_of_a_placement_it_names_to_its_owner_alone() {
        let schema = SchemaFingerprint::from_digest([1; 32]);
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(1).into(),
            domain: domain("owned_replicas"),
            kind: ModelKind::Deduplicator,
            identifier: named("dedup"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
            state: RuntimeState::Deduplicator { schema },
        };
        let replicas = BTreeSet::from([named::<ClusterNodeName>("node-3")]);

        let with_primary = deduplicator_assignment(schema, Some(named("node-1")));
        assert_eq!(
            with_primary.owned_replicas(&placement, &named("node-1")),
            Some(&replicas)
        );
        assert_eq!(
            with_primary.owned_replicas(&placement, &named("node-2")),
            None,
            "an executor beside the primary owns nothing"
        );

        let without_primary = deduplicator_assignment(schema, None);
        assert_eq!(
            without_primary.owned_replicas(&placement, &named("node-2")),
            Some(&replicas)
        );
        assert_eq!(
            without_primary.owned_replicas(&placement, &named("node-3")),
            None,
            "a replica that executes nothing owns nothing"
        );

        let replaced = deduplicator_assignment(SchemaFingerprint::from_digest([2; 32]), None);
        assert_eq!(
            replaced.owned_replicas(&placement, &named("node-1")),
            None,
            "an assignment of another state gives this placement nothing"
        );
        let unowned = ScheduledStateAssignment {
            checkpoint_owners: None,
            ..without_primary
        };
        assert_eq!(unowned.owned_replicas(&placement, &named("node-1")), None);
    }

    #[test]
    fn retained_checkpoint_assignment_fences_replaced_identity_and_entity_removal() {
        let runtime = Runtime::new();
        let domain = domain("retained_guest");
        let processor: ModelName = named("guest");
        let entity =
            DomainNodeRef::node_in(domain.clone(), ModelKind::WasmProcessor, processor.clone());
        let schema = SchemaFingerprint::from_digest([1; 32]);
        runtime.publish_state_assignment(
            entity.clone(),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: schema,
                    wasm_state_generations: Some(WasmStateGenerations::first()),
                },
                checkpoint_owners: None,
            },
        );
        let state = runtime
            .replicated_wasm_processor_state(RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                kind: ModelKind::WasmProcessor,
                identifier: processor,
                unit: nervix_models::Unit::SINGLE,
                branch_key: None,
                state: RuntimeState::WasmProcessor {
                    schema,
                    generation: WasmStateGeneration::FIRST,
                },
            })
            .assured("the guest binds the current assignment");
        assert!(matches!(
            runtime
                .wasm_checkpoint_boundary(&state)
                .assured("the current guest reaches local durability"),
            wasm_state::WasmCheckpointBoundary::LocalStorage
        ));

        runtime.publish_state_assignment(
            entity,
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([2; 32]),
                    wasm_state_generations: Some(WasmStateGenerations::first()),
                },
                checkpoint_owners: None,
            },
        );
        let superseded = runtime
            .wasm_checkpoint_boundary(&state)
            .err()
            .assured("a replaced identity fences the guest's retained assignment");
        assert!(matches!(
            superseded.current_context(),
            StateReplicationError::Superseded { .. }
        ));
        runtime.clear_state_identities(&domain);
        assert!(state.assignment.load().is_none());
        assert!(matches!(
            runtime
                .wasm_checkpoint_boundary(&state)
                .err()
                .assured("entity removal also fences the retained assignment")
                .current_context(),
            StateReplicationError::Superseded { .. }
        ));
    }
}
