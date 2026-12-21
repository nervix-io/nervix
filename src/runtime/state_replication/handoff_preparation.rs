//! Preparation of a planned ownership handoff's state on its destination.
//!
//! Layer: data plane.
//!
//! - **Owns.** The durable preparation a destination keeps of the state a planned move carries to
//!   it.
//! - **Depends on.** The entity gate holds of this node, the committed schedule's base for the
//!   move and the state store.
//! - **Must not know.** Plexus parsing, schedule planning or external connector configuration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a planned move prepares each moved unit's state on its destination once"
    )
)]

use super::*;

impl Runtime {
    pub(crate) async fn prepare_ownership_handoff_state(
        &self,
        request: nervix_interconnect::PrepareOwnershipHandoffStateRequest,
    ) -> OwnershipHandoffResult<()> {
        let nervix_interconnect::PrepareOwnershipHandoffStateRequest {
            coordination,
            operation_id,
            source,
            destination,
            source_incarnation,
            destination_incarnation,
            domain,
            entity,
            unit,
            base_schedule_fingerprint,
            target_schedule_fingerprint,
            input,
        } = request;
        let domain = &domain;
        let entity = &entity;
        let member = NodeUnitRef::new(entity.clone(), unit);
        if !self.entity_gate_operation_owns_unit(
            &coordination,
            domain,
            &member,
            EntityGatePurpose::OwnershipHandoff,
        ) {
            return Err(OwnershipHandoffError::participant(format!(
                "coordination identity '{coordination}' does not hold the ownership gate for {} \
                 '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str()
            )));
        }
        self.verify_local_handoff_schedule(domain, &member, base_schedule_fingerprint)?;
        let mut decoded = self
            .decode_ownership_handoff_input(domain, entity, unit, &source, input)
            .await?;
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        self.prepare_ownership_handoff_wasm_guests(domain, &scheduled, &decoded)
            .await?;
        decoded.sort_by(|(left, _), (right, _)| {
            u8::from(left.state.kind())
                .cmp(&u8::from(right.state.kind()))
                .then_with(|| {
                    left.branch_key
                        .as_ref()
                        .map(BranchKey::as_str)
                        .cmp(&right.branch_key.as_ref().map(BranchKey::as_str))
                })
        });
        let entity_ref = DomainNodeUnitRef::new(entity.in_domain(domain), unit);
        let (activation, _) = watch::channel(OwnershipHandoffActivation::Prepared);
        let replacement = PreparedRuntimeStateHandoff {
            coordination,
            operation_id,
            source,
            destination,
            source_incarnation,
            destination_incarnation,
            unit,
            base_schedule_fingerprint,
            target_schedule_fingerprint,
            activation_authorization:
                OwnershipHandoffActivationAuthorization::AuthorizedByPreparation,
            activation,
            checkpoints: decoded,
        };
        match self
            .inner
            .prepared_runtime_state_handoffs
            .entry(entity_ref.clone())
        {
            nervix_primitives::collections::dash_map::Entry::Occupied(mut entry) => {
                let existing = entry.get();
                let same_preparation = existing.coordination == replacement.coordination
                    && existing.operation_id == replacement.operation_id
                    && existing.source == replacement.source
                    && existing.destination == replacement.destination
                    && existing.source_incarnation == replacement.source_incarnation
                    && existing.destination_incarnation == replacement.destination_incarnation
                    && existing.unit == replacement.unit
                    && existing.base_schedule_fingerprint == replacement.base_schedule_fingerprint
                    && existing.target_schedule_fingerprint
                        == replacement.target_schedule_fingerprint
                    && existing.checkpoints == replacement.checkpoints;
                if same_preparation {
                    return Ok(());
                }

                let existing_gate_is_held = self.entity_gate_operation_owns_unit(
                    &existing.coordination,
                    domain,
                    &NodeUnitRef::new(entity.clone(), existing.unit),
                    EntityGatePurpose::OwnershipHandoff,
                );
                if existing_gate_is_held {
                    return Err(OwnershipHandoffError::participant(format!(
                        "{} '{}' already has a different ownership handoff preparation",
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    )));
                }

                if let Some(store) = self.inner.state_store.as_ref() {
                    let replaced_transition = RuntimeStateHandoffTransition {
                        coordination: &existing.coordination,
                        operation_id: &existing.operation_id,
                        source: &existing.source,
                        destination: &existing.destination,
                        source_incarnation: existing.source_incarnation,
                        destination_incarnation: existing.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit: existing.unit,
                        base_schedule_fingerprint: existing.base_schedule_fingerprint,
                        target_schedule_fingerprint: existing.target_schedule_fingerprint,
                    };
                    let replacement_transition = RuntimeStateHandoffTransition {
                        coordination: &replacement.coordination,
                        operation_id: &replacement.operation_id,
                        source: &replacement.source,
                        destination: &replacement.destination,
                        source_incarnation: replacement.source_incarnation,
                        destination_incarnation: replacement.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit,
                        base_schedule_fingerprint: replacement.base_schedule_fingerprint,
                        target_schedule_fingerprint: replacement.target_schedule_fingerprint,
                    };
                    store
                        .replace_handoff_preparation(
                            &replaced_transition,
                            &replacement_transition,
                            &replacement.checkpoints,
                        )
                        .change_context(OwnershipHandoffError::Persistence)?;
                }
                entry.insert(replacement);
            }
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                if let Some(store) = self.inner.state_store.as_ref() {
                    let transition = RuntimeStateHandoffTransition {
                        coordination: &replacement.coordination,
                        operation_id: &replacement.operation_id,
                        source: &replacement.source,
                        destination: &replacement.destination,
                        source_incarnation: replacement.source_incarnation,
                        destination_incarnation: replacement.destination_incarnation,
                        entity: &entity_ref.entity,
                        unit,
                        base_schedule_fingerprint: replacement.base_schedule_fingerprint,
                        target_schedule_fingerprint: replacement.target_schedule_fingerprint,
                    };
                    store
                        .persist_handoff_preparation(&transition, &replacement.checkpoints)
                        .change_context(OwnershipHandoffError::Persistence)?;
                }
                entry.insert(replacement);
            }
        }
        Ok(())
    }
}
