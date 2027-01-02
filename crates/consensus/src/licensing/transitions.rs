//! Committed transition identities, signed acknowledgements and receipt-time impact.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Grant history and the immutable offline bound of an unacknowledged grant.
//! - **Depends on.** Verified decisions, replicated usage and shared impact arithmetic.
//! - **Must not know.** Physical clocks, HTTP, admission owners or graph execution.

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_licensing_protocol::{
    conditions::{Capability, FREE_POLICY, UsageConditions},
    document::DocumentLimits,
    documents::{
        AffectedConditions, DecisionStatus, Transition, TransitionReason, TransitionTrigger,
    },
    impact::{
        EffectiveUsage, ImpactContext, ImpactTarget, TransitionPolicy, UsageSnapshot, assess_impact,
    },
};
use nervix_models::Timestamp;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{LicenseDecisionError, LicensingEnvironment, LicensingMode, LicensingRecord};
use crate::ClusterIdentity;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TransitionAuthorization {
    Pending { valid_until: Option<Timestamp> },
    Acknowledged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedTransition {
    pub transition: Transition,
    /// A pending bound is captured from the introducing decision and cannot renew on refresh.
    pub(super) authorization: TransitionAuthorization,
}

impl CommittedTransition {
    pub fn acknowledged(&self) -> bool {
        matches!(self.authorization, TransitionAuthorization::Acknowledged)
    }

    pub fn until(&self) -> Timestamp {
        let deadline = Timestamp::try_from(self.transition.deadline)
            .assured("committed transition deadlines were validated on admission");
        match self.authorization {
            TransitionAuthorization::Pending {
                valid_until: Some(bound),
            } => deadline.min(bound),
            _ => deadline,
        }
    }
}

#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct CommittedLicenseTransitions(
    #[rkyv(with = super::archive::Json)] BTreeMap<Uuid, CommittedTransition>,
);

impl CommittedLicenseTransitions {
    pub(super) fn insert_pending(
        &mut self,
        transition: Transition,
        valid_until: Option<Timestamp>,
    ) {
        self.0
            .entry(transition.transition_id)
            .or_insert(CommittedTransition {
                transition,
                authorization: TransitionAuthorization::Pending { valid_until },
            });
    }
    pub fn values(&self) -> impl Iterator<Item = &CommittedTransition> {
        self.0.values()
    }

    pub fn reported(&self) -> Vec<Transition> {
        self.values()
            .map(|entry| entry.transition.clone())
            .collect()
    }

    pub(super) fn revisions(&self) -> impl Iterator<Item = u64> + '_ {
        self.values().flat_map(|entry| {
            [
                entry.transition.from_conditions_revision,
                entry.transition.to_conditions_revision,
            ]
        })
    }

    pub(super) fn effective_values(&self) -> Vec<Transition> {
        self.values()
            .map(|entry| {
                let mut transition = entry.transition.clone();
                transition.deadline = entry.until().into_datetime();
                transition
            })
            .collect()
    }

    fn bounded(self, limits: DocumentLimits) -> error_stack::Result<Self, LicenseDecisionError> {
        if !self.validate() {
            return Err(Report::new(LicenseDecisionError::Metadata));
        }
        let written = nervix_bounded_write::BoundedWriter::write_with(limits.bytes, |writer| {
            serde_json::to_writer(writer, &self)
        })
        .change_context(LicenseDecisionError::Bounds)?;
        if matches!(written, nervix_bounded_write::BoundedWrite::Complete(_)) {
            Ok(self)
        } else {
            Err(Report::new(LicenseDecisionError::Bounds))
        }
    }

    /// Adopts the service's signed acknowledgement for transitions the cluster still holds.
    ///
    /// A transition ended by an earlier improvement (such as re-enabling a capability) is never
    /// resurrected if a later decision still echoes it, and an individual condition stripped from
    /// a multi-condition transition by an earlier improvement is not restored.
    pub(super) fn acknowledge(
        held: Option<Self>,
        signed: &[Transition],
        limits: DocumentLimits,
    ) -> error_stack::Result<Self, LicenseDecisionError> {
        let mut committed = held.unwrap_or_default();
        for transition in signed {
            if let Some(existing) = committed.0.get_mut(&transition.transition_id) {
                existing.transition.started_at = transition.started_at;
                existing.transition.deadline = transition.deadline;
                existing.authorization = TransitionAuthorization::Acknowledged;
            }
        }
        committed.bounded(limits)
    }

    /// Ends the grants the target makes unnecessary: a quota it raises to fit its usage again,
    /// and a capability it enables again. A transition left keeping nothing is removed.
    fn improve(
        &mut self,
        target: &UsageConditions,
        usage: &UsageSnapshot,
    ) -> error_stack::Result<(), LicenseDecisionError> {
        for entry in self.0.values_mut() {
            match &mut entry.transition.affected {
                AffectedConditions::Quotas(quotas) => quotas.retain(|affected| {
                    let Some(&count) = usage.quotas.get(&affected.condition) else {
                        return true;
                    };
                    !target.quota(&affected.condition).is_ok_and(|quota| {
                        quota != affected.target
                            && !quota.is_reduction_from(affected.target)
                            && quota.admits(count)
                    })
                }),
                AffectedConditions::Capabilities(capabilities) => capabilities.retain(|affected| {
                    !matches!(
                        target.capability(&affected.condition),
                        Ok(Capability::Enabled)
                    )
                }),
            }
        }
        self.0
            .retain(|_, entry| !entry.transition.affected.is_empty());
        Ok(())
    }

    pub(super) fn validate(&self) -> bool {
        self.0.iter().all(|(id, entry)| {
            let transition = &entry.transition;
            *id == transition.transition_id
                && transition.deadline >= transition.started_at
                && transition.affected.check_entries().is_ok()
                && Timestamp::try_from(transition.started_at).is_ok()
                && Timestamp::try_from(transition.deadline).is_ok()
        })
    }
}

impl LicensingRecord {
    /// Called in the same state-machine apply as the accepted decision, using that cut's usage.
    pub(super) fn assess_decision(
        mut self,
        previous: &Self,
        identity: &ClusterIdentity,
        usage: UsageSnapshot,
        environment: &LicensingEnvironment,
    ) -> error_stack::Result<Self, LicenseDecisionError> {
        let LicensingMode::Activated(activation) = &self.mode else {
            return Ok(self);
        };
        let Some(Ok(verified)) = self.verify(identity, environment) else {
            return Ok(self);
        };
        let decision = &verified.decision;
        // A decision changes what the decision in force for the same activation granted. A new
        // activation, after a release or in place of an expired one, starts from the free
        // policy: what another activation granted is no condition in force for it.
        let same_activation = match &previous.mode {
            LicensingMode::Activated(held) => {
                held.binding.activation_id == activation.binding.activation_id
            }
            LicensingMode::Free { .. } | LicensingMode::Released(_) => false,
        };
        let (old_revision, old_usage) = match previous.verify(identity, environment) {
            Some(Ok(verified)) if same_activation => {
                let old = &verified.decision;
                let usage = if old.status == DecisionStatus::Active
                    && previous.licensing_time.into_datetime() < old.timing.term_ends_at
                {
                    old.conditions.usage.clone()
                } else {
                    FREE_POLICY.usage()
                };
                (old.conditions.conditions_revision, usage)
            }
            Some(Ok(_)) | Some(Err(_)) | None => (0, FREE_POLICY.usage()),
        };
        let target = if decision.status == DecisionStatus::Active
            && self.licensing_time.into_datetime() < decision.timing.term_ends_at
        {
            decision.conditions.usage.clone()
        } else {
            FREE_POLICY.usage()
        };
        let held = match &previous.mode {
            LicensingMode::Activated(held) if same_activation => {
                held.transitions.effective_values()
            }
            _ => Vec::new(),
        };
        let generated = assess_impact(
            EffectiveUsage {
                conditions: &old_usage,
                transitions: &held,
            },
            if decision.status == DecisionStatus::Expired {
                ImpactTarget::Expired
            } else {
                ImpactTarget::Usage(&target)
            },
            &usage,
            TransitionPolicy::from_operating(&decision.conditions.operating)
                .change_context(LicenseDecisionError::Metadata)?,
            ImpactContext {
                from_conditions_revision: old_revision,
                to_conditions_revision: decision.conditions.conditions_revision,
                started_at: activation.decision.received_at.into_datetime(),
                trigger: TransitionTrigger::Decision {
                    decision_id: decision.decision_id,
                },
                reason: TransitionReason::PlanChanged,
            },
            environment.limits().bytes,
        )
        .change_context(LicenseDecisionError::Metadata)?;
        let LicensingMode::Activated(activation) = &mut self.mode else {
            unreachable!("the accepted mode was checked above");
        };
        if decision.status == DecisionStatus::Expired {
            activation.transitions = CommittedLicenseTransitions::default();
        } else {
            activation.transitions.improve(&target, &usage)?;
        }
        let valid_until = decision
            .timing
            .valid_until
            .map(Timestamp::try_from)
            .transpose()
            .change_context(LicenseDecisionError::Timestamp)?;
        for transition in generated {
            activation
                .transitions
                .insert_pending(transition, valid_until);
        }
        activation.transitions = activation
            .transitions
            .clone()
            .bounded(environment.limits())?;
        Ok(self)
    }

    pub(super) fn assess_term_tick(
        &mut self,
        identity: &ClusterIdentity,
        previous_time: Timestamp,
        usage: UsageSnapshot,
        environment: &LicensingEnvironment,
    ) -> error_stack::Result<(), LicenseDecisionError> {
        let Some(Ok(verified)) = self.verify(identity, environment) else {
            return Ok(());
        };
        let decision = &verified.decision;
        let now = self.licensing_time.into_datetime();
        if previous_time.into_datetime() >= decision.timing.term_ends_at
            || now < decision.timing.term_ends_at
        {
            return Ok(());
        }
        let LicensingMode::Activated(activation) = &mut self.mode else {
            return Ok(());
        };
        let target = FREE_POLICY.usage();
        let held = activation.transitions.effective_values();
        let generated = assess_impact(
            EffectiveUsage {
                conditions: &decision.conditions.usage,
                transitions: &held,
            },
            ImpactTarget::Usage(&target),
            &usage,
            TransitionPolicy::from_operating(&decision.conditions.operating)
                .change_context(LicenseDecisionError::Metadata)?,
            ImpactContext {
                from_conditions_revision: decision.conditions.conditions_revision,
                to_conditions_revision: decision.conditions.conditions_revision,
                started_at: now,
                trigger: TransitionTrigger::Tick {
                    decision_id: decision.decision_id,
                },
                reason: TransitionReason::TermEnded,
            },
            environment.limits().bytes,
        )
        .change_context(LicenseDecisionError::Metadata)?;
        activation.transitions.improve(&target, &usage)?;
        let valid_until = decision
            .timing
            .valid_until
            .map(Timestamp::try_from)
            .transpose()
            .change_context(LicenseDecisionError::Timestamp)?;
        for transition in generated {
            activation
                .transitions
                .insert_pending(transition, valid_until);
        }
        activation.transitions = activation
            .transitions
            .clone()
            .bounded(environment.limits())?;
        Ok(())
    }
}
