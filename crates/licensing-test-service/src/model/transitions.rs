//! The scenario service's bounded transition acknowledgement and administrator extension.
//!
//! Layer: test harness.
//! - **Owns.** Receipt-window clamping and signed transition echoes for public scenarios.
//! - **Depends on.** The fixture's activation decisions and shared transition vocabulary.
//! - **Must not know.** Cluster policy, storage or graph execution.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_licensing_protocol::{
    conditions::{Capability, OperatingConditions},
    documents::{AffectedConditions, Decision, DecisionStatus, Transition},
    impact::TransitionPolicy,
    problems::ProblemKind,
};
use uuid::Uuid;

use super::{HeldActivation, Model};

/// What a decision that introduced a conditions revision fixes for the transitions it causes: when
/// it was issued, and the signed grace of each kind of transition.
#[derive(Clone, Copy)]
pub(super) struct TransitionAuthority {
    introduced: DateTime<Utc>,
    policy: TransitionPolicy,
}

impl TransitionAuthority {
    pub(super) fn new(introduced: DateTime<Utc>, operating: &OperatingConditions) -> Self {
        Self {
            introduced,
            policy: TransitionPolicy::from_operating(operating)
                .assured("validated fixture plans bound both graces"),
        }
    }
}

pub(super) fn acknowledge(
    held: &HeldActivation,
    decision: &mut Decision,
    reported: &[Transition],
    now: DateTime<Utc>,
) -> Result<(), ProblemKind> {
    let mut accepted: BTreeMap<Uuid, Transition> = held
        .decision
        .transitions
        .iter()
        .chain(&decision.transitions)
        .map(|transition| (transition.transition_id, transition.clone()))
        .collect();
    let skew = TimeDelta::seconds(300);
    let upper = now
        .checked_add_signed(skew)
        .ok_or(ProblemKind::BindingMismatch)?;
    for transition in reported {
        if accepted.contains_key(&transition.transition_id) {
            continue;
        }
        let authority = if let Some(authority) = held
            .transition_authority
            .get(&transition.to_conditions_revision)
        {
            *authority
        } else if transition.to_conditions_revision == decision.conditions.conditions_revision {
            TransitionAuthority::new(decision.issued_at, &decision.conditions.operating)
        } else {
            return Err(ProblemKind::BindingMismatch);
        };
        if transition.affected.check_entries().is_err() {
            return Err(ProblemKind::BindingMismatch);
        }
        let lower = authority
            .introduced
            .checked_sub_signed(skew)
            .ok_or(ProblemKind::BindingMismatch)?;
        let mut acknowledged = transition.clone();
        acknowledged.started_at = acknowledged.started_at.clamp(lower, upper);
        let seconds = authority.policy.grace_seconds(&transition.affected);
        let seconds = i64::try_from(seconds).map_err(|_| ProblemKind::BindingMismatch)?;
        let grace = TimeDelta::try_seconds(seconds).ok_or(ProblemKind::BindingMismatch)?;
        acknowledged.deadline = acknowledged
            .started_at
            .checked_add_signed(grace)
            .ok_or(ProblemKind::BindingMismatch)?;
        accepted.insert(acknowledged.transition_id, acknowledged);
    }
    if decision.status == DecisionStatus::Active {
        for transition in accepted.values_mut() {
            if let AffectedConditions::Capabilities(capabilities) = &mut transition.affected {
                capabilities.retain(|affected| {
                    !matches!(
                        decision.conditions.usage.capability(&affected.condition),
                        Ok(Capability::Enabled)
                    )
                });
            }
        }
        accepted.retain(|_, transition| !transition.affected.is_empty());
    }
    accepted.retain(|_, transition| transition.deadline > decision.issued_at);
    decision.transitions = accepted.into_values().collect();
    Ok(())
}

impl Model {
    pub fn extend_transitions(&mut self, duration: std::time::Duration) {
        let delta = TimeDelta::from_std(duration).assured("scenario extension fits chrono");
        for activation in self.activations.values_mut() {
            for transition in &mut activation.decision.transitions {
                transition.deadline = transition
                    .deadline
                    .checked_add_signed(delta)
                    .verified("bounded scenario deadline fits chrono");
            }
        }
    }
}
