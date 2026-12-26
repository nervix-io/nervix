//! The stored shape of prepared ownership handoffs and forced recoveries.
//!
//! Layer: infrastructure.
//! - **Owns.** The keys and records of stored handoff and forced-recovery preparations, which
//!   reference held copies instead of embedding payloads, and the holds those references keep on
//!   their chunk sets while a record exists.
//! - **Depends on.** The state store's namespaces, chunk naming and copy holds.
//! - **Must not know.** How a preparation is negotiated, activated or transferred between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use super::*;

/// One checkpoint a preparation keeps: a reference to the copy this store holds in pieces, never
/// its payload.
#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct StoredHandoffCheckpoint {
    placement: nervix_interconnect::StatePlacementEnvelope,
    copy: CheckpointMetadata,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct StoredHandoffPreparation {
    coordination: CoordinationIdentity,
    operation_id: String,
    source: ClusterNodeName,
    destination: ClusterNodeName,
    source_incarnation: ClusterNodeIncarnation,
    destination_incarnation: ClusterNodeIncarnation,
    domain: DomainName,
    kind: ModelKind,
    identifier: ModelName,
    unit: Unit,
    base_schedule_fingerprint: [u8; 32],
    target_schedule_fingerprint: [u8; 32],
    /// The restore generation of the namespace its copies' chunks are written in, or `None` for
    /// the initial namespace.
    namespace: Option<u64>,
    checkpoints: Vec<StoredHandoffCheckpoint>,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct StoredForcedRecoveryPreparation {
    pub(super) recovery: ForcedRuntimeStateRecoveryIdentity,
    pub(super) destination_incarnation: ClusterNodeIncarnation,
    pub(super) target_schedule_fingerprint: [u8; 32],
    /// The restore generation of the namespace its copies' chunks are written in, or `None` for
    /// the initial namespace.
    namespace: Option<u64>,
    checkpoints: Vec<StoredHandoffCheckpoint>,
}

#[derive(Debug)]
pub(super) struct PersistedForcedRecoveryPreparation {
    pub(super) recovery: ForcedRuntimeStateRecoveryIdentity,
    pub(super) destination_incarnation: ClusterNodeIncarnation,
    pub(super) target_schedule_fingerprint: [u8; 32],
    pub(super) namespace: StateNamespace,
    pub(super) checkpoints: Vec<(RuntimeStatePlacement, CheckpointMetadata)>,
}

/// A participant retains its confirmation hold when its process restarts before the coordinator
/// publishes or discards the attempted takeover.
#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct StoredForcedRecoveryAcknowledgementHold {
    pub(super) request: nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    pub(super) source_lineage: CheckpointLineage,
}

impl RuntimeStateStore {
    pub(super) fn encode_forced_recovery_acknowledgement_hold(
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        source_lineage: CheckpointLineage,
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        rkyv::to_bytes::<rkyv::rancor::Error>(&StoredForcedRecoveryAcknowledgementHold {
            request: request.clone(),
            source_lineage,
        })
        .map(|bytes| bytes.to_vec())
        .change_context(RuntimePersistenceError::EncodeState)
    }

    pub(super) fn decode_forced_recovery_acknowledgement_hold(
        raw: &[u8],
    ) -> Result<StoredForcedRecoveryAcknowledgementHold, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        rkyv::from_bytes::<StoredForcedRecoveryAcknowledgementHold, rkyv::rancor::Error>(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)
    }
}

impl PersistedForcedRecoveryPreparation {
    pub(super) fn accepts(&self, transition: &ForcedRuntimeStateRecoveryTransition<'_>) -> bool {
        self.recovery.matches(transition)
            && self.destination_incarnation == transition.destination_incarnation
            && self.target_schedule_fingerprint == transition.target_schedule_fingerprint
    }
}

impl RuntimeStateStore {
    pub(super) fn handoff_preparation_key(
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Vec<u8> {
        let mut key = coordination.coordinator().as_str().as_bytes().to_vec();
        key.push(0);
        key.extend_from_slice(&coordination.process_epoch().to_be_bytes());
        key.extend_from_slice(&coordination.sequence().to_be_bytes());
        key.push(0);
        key.extend_from_slice(operation_id.as_bytes());
        key.push(0);
        key.extend_from_slice(domain.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(kind.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(identifier.as_str().as_bytes());
        append_unit_key(&mut key, unit);
        key
    }

    pub(super) fn forced_recovery_key(
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Vec<u8> {
        let mut key = domain.as_str().as_bytes().to_vec();
        key.push(0);
        key.extend_from_slice(kind.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(identifier.as_str().as_bytes());
        append_unit_key(&mut key, unit);
        key
    }

    /// The namespace `copies` are written in: they all belong to one domain's selected namespace
    /// when they were prepared. An empty preparation names the initial one.
    pub(super) fn prepared_namespace<'a>(
        copies: impl IntoIterator<Item = &'a HeldCopy>,
    ) -> StateNamespace {
        match copies.into_iter().next() {
            Some(copy) => copy.namespace(),
            None => StateNamespace::Initial,
        }
    }

    pub(super) fn stored_namespace(namespace: StateNamespace) -> Option<u64> {
        match namespace {
            StateNamespace::Initial => None,
            StateNamespace::Restored(generation) => Some(generation),
        }
    }

    fn namespace_of(stored: Option<u64>) -> StateNamespace {
        match stored {
            Some(generation) => StateNamespace::Restored(generation),
            None => StateNamespace::Initial,
        }
    }

    pub(super) fn encode_handoff_preparation(
        transition: &RuntimeStateHandoffTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        Self::encode_handoff_record(
            transition,
            Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            &checkpoints
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.metadata()))
                .collect::<Vec<_>>(),
        )
    }

    /// The stored record of a handoff preparation whose copies `checkpoints` reference in
    /// `namespace`.
    pub(super) fn encode_handoff_record(
        transition: &RuntimeStateHandoffTransition<'_>,
        namespace: StateNamespace,
        checkpoints: &[(RuntimeStatePlacement, CheckpointMetadata)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        let stored = StoredHandoffPreparation {
            coordination: transition.coordination.clone(),
            operation_id: transition.operation_id.to_string(),
            source: transition.source.clone(),
            destination: transition.destination.clone(),
            source_incarnation: transition.source_incarnation,
            destination_incarnation: transition.destination_incarnation,
            domain: transition.entity.domain.clone(),
            kind: transition.entity.kind(),
            identifier: transition.entity.identifier().clone(),
            unit: transition.unit,
            base_schedule_fingerprint: transition.base_schedule_fingerprint,
            target_schedule_fingerprint: transition.target_schedule_fingerprint,
            namespace: Self::stored_namespace(namespace),
            checkpoints: checkpoints
                .iter()
                .map(|(placement, copy)| StoredHandoffCheckpoint {
                    placement: placement.to_remote(),
                    copy: *copy,
                })
                .collect(),
        };
        rkyv::to_bytes::<rkyv::rancor::Error>(&stored)
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    pub(super) fn decode_handoff_preparation(
        raw: &[u8],
    ) -> Result<PersistedRuntimeStateHandoffPreparation, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        let stored = rkyv::from_bytes::<StoredHandoffPreparation, rkyv::rancor::Error>(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)?;
        Ok(PersistedRuntimeStateHandoffPreparation {
            coordination: stored.coordination,
            operation_id: stored.operation_id,
            source: stored.source,
            destination: stored.destination,
            source_incarnation: stored.source_incarnation,
            destination_incarnation: stored.destination_incarnation,
            domain: stored.domain,
            kind: stored.kind,
            identifier: stored.identifier,
            unit: stored.unit,
            base_schedule_fingerprint: stored.base_schedule_fingerprint,
            target_schedule_fingerprint: stored.target_schedule_fingerprint,
            namespace: Self::namespace_of(stored.namespace),
            checkpoints: stored
                .checkpoints
                .into_iter()
                .map(|checkpoint| (checkpoint.placement, checkpoint.copy))
                .collect(),
        })
    }

    pub(in crate::runtime) fn encode_forced_recovery_preparation(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        Self::encode_forced_recovery_record(
            transition,
            Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            &checkpoints
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.metadata()))
                .collect::<Vec<_>>(),
        )
    }

    /// The stored record of a forced recovery preparation whose copies `checkpoints` reference
    /// in `namespace`.
    pub(super) fn encode_forced_recovery_record(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        namespace: StateNamespace,
        checkpoints: &[(RuntimeStatePlacement, CheckpointMetadata)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        let stored = StoredForcedRecoveryPreparation {
            recovery: transition.identity(),
            destination_incarnation: transition.destination_incarnation,
            target_schedule_fingerprint: transition.target_schedule_fingerprint,
            namespace: Self::stored_namespace(namespace),
            checkpoints: checkpoints
                .iter()
                .map(|(placement, copy)| StoredHandoffCheckpoint {
                    placement: placement.to_remote(),
                    copy: *copy,
                })
                .collect(),
        };
        rkyv::to_bytes::<rkyv::rancor::Error>(&stored)
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    pub(super) fn decode_forced_recovery_preparation(
        raw: &[u8],
    ) -> Result<PersistedForcedRecoveryPreparation, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        let stored =
            rkyv::from_bytes::<StoredForcedRecoveryPreparation, rkyv::rancor::Error>(&aligned)
                .change_context(RuntimePersistenceError::DecodeState)?;
        let checkpoints = stored
            .checkpoints
            .into_iter()
            .map(|checkpoint| {
                RuntimeStatePlacement::from_remote(checkpoint.placement)
                    .map(|placement| (placement, checkpoint.copy))
                    .change_context(RuntimePersistenceError::DecodeState)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PersistedForcedRecoveryPreparation {
            recovery: stored.recovery,
            destination_incarnation: stored.destination_incarnation,
            target_schedule_fingerprint: stored.target_schedule_fingerprint,
            namespace: Self::namespace_of(stored.namespace),
            checkpoints,
        })
    }

    /// The chunk sets the references of a stored preparation name, in `namespace`.
    fn preparation_addresses<'a>(
        namespace: StateNamespace,
        checkpoints: impl IntoIterator<Item = (&'a RuntimeStatePlacement, &'a CheckpointMetadata)>,
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        checkpoints
            .into_iter()
            .map(|(placement, copy)| Ok(chunk_prefix(&namespace.key(placement)?, copy)))
            .collect()
    }

    /// The chunk sets the stored handoff preparation `raw` names.
    pub(super) fn handoff_record_addresses(
        raw: &[u8],
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        let prepared = Self::decode_handoff_preparation(raw)?;
        let checkpoints = prepared
            .checkpoints
            .into_iter()
            .map(|(placement, copy)| {
                RuntimeStatePlacement::from_remote(placement)
                    .map(|placement| (placement, copy))
                    .change_context(RuntimePersistenceError::DecodeState)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::preparation_addresses(
            prepared.namespace,
            checkpoints
                .iter()
                .map(|(placement, copy)| (placement, copy)),
        )
    }

    /// The chunk sets the stored forced recovery preparation `raw` names.
    pub(super) fn forced_recovery_record_addresses(
        raw: &[u8],
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        let prepared = Self::decode_forced_recovery_preparation(raw)?;
        Self::preparation_addresses(
            prepared.namespace,
            prepared
                .checkpoints
                .iter()
                .map(|(placement, copy)| (placement, copy)),
        )
    }

    /// Hold the chunk sets a stored preparation names for as long as its record exists. Runs under
    /// the installation barrier.
    pub(super) fn hold_record(&self, addresses: Vec<Vec<u8>>) {
        for address in addresses {
            self.copy_holds.add(address);
        }
    }

    /// Release what [`Self::hold_record`] held for a record that is gone.
    pub(super) fn release_record(&self, addresses: &[Vec<u8>]) {
        for address in addresses {
            self.copy_holds.release(address);
        }
    }

    /// Hold `copies`, the references a stored handoff preparation keeps, as the runtime's own
    /// copies of them while it keeps the preparation in memory.
    pub(in crate::runtime) fn hold_prepared_copies(
        &self,
        prepared: &PersistedRuntimeStateHandoffPreparation,
    ) -> Result<Vec<(RuntimeStatePlacement, HeldCopy)>, Report<RuntimePersistenceError>> {
        let writer = self.latest_snapshot_writer();
        writer.with_installation(|| {
            prepared
                .checkpoints
                .iter()
                .map(|(placement, copy)| {
                    let placement = RuntimeStatePlacement::from_remote(placement.clone())
                        .change_context(RuntimePersistenceError::DecodeState)?;
                    let held = writer.hold_in(prepared.namespace, &placement, *copy)?;
                    Ok((placement, held))
                })
                .collect()
        })
    }

    pub(super) fn encode_forced_recovery_completion(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        rkyv::to_bytes::<rkyv::rancor::Error>(&transition.identity())
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    pub(super) fn decode_forced_recovery_completion(
        raw: &[u8],
    ) -> Result<ForcedRuntimeStateRecoveryIdentity, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        rkyv::from_bytes::<ForcedRuntimeStateRecoveryIdentity, rkyv::rancor::Error>(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)
    }
}
