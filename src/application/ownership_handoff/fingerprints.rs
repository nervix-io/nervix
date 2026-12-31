//! Schedule fingerprints that fence ownership handoff and forced recovery preparations.
//!
//! Layer: control plane.
//!
//! - **Owns.** Computing the base and target ownership fingerprints for every unit a planned
//!   handoff or forced recovery moves or reads.
//! - **Depends on.** The registry's `OwnershipFingerprints` and the parent module's move layout
//!   types.
//! - **Must not know.** How preparations are sent over the interconnect or committed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use super::*;

pub(super) fn ownership_fingerprints(
    scheduled: &ScheduledDomain,
) -> OwnershipHandoffResult<OwnershipFingerprints<'_>> {
    OwnershipFingerprints::of(scheduled)
        .map_err(|error| OwnershipHandoffError::schedule(format!("{error:#}")))
}

/// What the preparation of one unit is fenced by: the unit's ownership before its move commits and
/// after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct UnitHandoffFingerprints {
    pub(super) base: [u8; 32],
    pub(super) target: [u8; 32],
}

/// What the preparation of every unit a handoff moves or reads is fenced by.
#[derive(Debug, Clone)]
pub(super) struct HandoffFingerprints {
    units: BTreeMap<NodeUnitRef, UnitHandoffFingerprints>,
}

/// Which predecessor fingerprint a handoff preparation validates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseFingerprintScope {
    PlannedHandoff,
    ForcedRecovery,
}

impl HandoffFingerprints {
    pub(super) fn of(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
    ) -> OwnershipHandoffResult<Self> {
        Self::collect(
            current,
            planned,
            moves,
            BaseFingerprintScope::PlannedHandoff,
        )
    }

    pub(super) fn for_forced_recovery(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
    ) -> OwnershipHandoffResult<Self> {
        Self::collect(
            current,
            planned,
            moves,
            BaseFingerprintScope::ForcedRecovery,
        )
    }

    fn collect(
        current: &ScheduledDomain,
        planned: &ScheduledDomain,
        moves: &[PlannedOwnershipMove],
        scope: BaseFingerprintScope,
    ) -> OwnershipHandoffResult<Self> {
        let current = ownership_fingerprints(current)?;
        let planned = ownership_fingerprints(planned)?;
        let mut units = BTreeMap::new();
        for moved in moves {
            let mut read = vec![NodeUnitRef::new(moved.entity.clone(), moved.unit)];
            match &moved.input {
                PlannedOwnershipInput::Unit => {}
                PlannedOwnershipInput::IngestorUnits(layout) => {
                    for (unit, _) in &layout.sources {
                        read.push(NodeUnitRef::new(moved.entity.clone(), *unit));
                    }
                }
            }
            for unit in read {
                let base = match scope {
                    BaseFingerprintScope::PlannedHandoff => current.base(&unit),
                    BaseFingerprintScope::ForcedRecovery => current.forced_recovery_base(&unit),
                };
                let fingerprints = UnitHandoffFingerprints {
                    base,
                    target: planned.target(&unit),
                };
                units.insert(unit, fingerprints);
            }
        }
        Ok(Self { units })
    }

    pub(super) fn of_unit(&self, entity: &NodeRef, unit: Unit) -> UnitHandoffFingerprints {
        *self
            .units
            .get(&NodeUnitRef::new(entity.clone(), unit))
            .verified("a handoff fingerprints every unit its moves name before it prepares any")
    }
}
