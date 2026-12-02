//! Pure impact arithmetic for the cluster quotas and capabilities the catalog declares.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reduction and removal detection, deterministic transition identity and checked grace
//!   deadlines.
//! - **Depends on.** Effective usage supplied by the caller, the catalog and signed operating values.
//! - **Must not know.** Runtime admission, clocks, graphs, consensus mutation or networking.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use chrono::{DateTime, TimeDelta, Utc};
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;

use crate::{
    conditions::{
        CAPABILITY_GRACE, CATALOG, Capability, Catalog, ConditionDuration, ConditionShape,
        OperatingConditions, QUOTA_GRACE, Quota, UsageConditions,
    },
    document::encode_json,
    documents::{
        AffectedCapability, AffectedConditions, AffectedQuota, Transition, TransitionReason,
        TransitionTrigger,
    },
};

/// The committed usage of each cluster quota the catalog declares, keyed by condition name and
/// measured by that quota's owner. Licensing never limits base features, and the current catalog
/// declares no cluster quota, so a cluster measures none yet; a capability's own limit brings its
/// owner's measure.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsageSnapshot {
    pub quotas: BTreeMap<String, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransitionPolicy {
    pub quota_reduction_grace_seconds: u64,
    pub capability_removal_grace_seconds: u64,
}

impl TransitionPolicy {
    pub fn from_operating(operating: &OperatingConditions) -> Result<Self, Report<ImpactError>> {
        let quota = operating
            .duration(QUOTA_GRACE)
            .change_context(ImpactError::Conditions)?;
        let capability = operating
            .duration(CAPABILITY_GRACE)
            .change_context(ImpactError::Conditions)?;
        let (
            ConditionDuration::Bounded { seconds: quota },
            ConditionDuration::Bounded {
                seconds: capability,
            },
        ) = (quota, capability)
        else {
            return Err(Report::new(ImpactError::UnboundedGrace));
        };
        Ok(Self {
            quota_reduction_grace_seconds: quota,
            capability_removal_grace_seconds: capability,
        })
    }

    /// The grace of a transition that keeps `affected`: one grace for each kind of condition.
    pub fn grace_seconds(self, affected: &AffectedConditions) -> u64 {
        match affected {
            AffectedConditions::Quotas(_) => self.quota_reduction_grace_seconds,
            AffectedConditions::Capabilities(_) => self.capability_removal_grace_seconds,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ImpactContext {
    pub from_conditions_revision: u64,
    pub to_conditions_revision: u64,
    pub started_at: DateTime<Utc>,
    pub trigger: TransitionTrigger,
    pub reason: TransitionReason,
}

pub enum ImpactTarget<'a> {
    Usage(&'a UsageConditions),
    Expired,
}

/// The target already committed, together with the grants still held by its owner. Each grant
/// covers only its additional amount; the original deadline is never rewritten by assessment.
pub struct EffectiveUsage<'a> {
    pub conditions: &'a UsageConditions,
    pub transitions: &'a [Transition],
}

impl EffectiveUsage<'_> {
    pub fn quota(&self, name: &str, at: DateTime<Utc>) -> Result<Quota, Report<ImpactError>> {
        let base = self
            .conditions
            .quota(name)
            .change_context(ImpactError::Conditions)?;
        let Quota::Bounded { value: base } = base else {
            return Ok(Quota::Unlimited);
        };
        let mut allowance = base;
        let mut ceiling = base;
        for transition in self.transitions {
            if transition.started_at > at || transition.deadline <= at {
                continue;
            }
            let AffectedConditions::Quotas(quotas) = &transition.affected else {
                continue;
            };
            for affected in quotas {
                if affected.condition != name {
                    continue;
                }
                let additional = affected.additional_allowance()?;
                // The final sum is capped by a u64 usage ceiling. Saturating the intermediate
                // sum is exact for that cap, including overlapping signed full-width grants.
                #[cfg_attr(
                    nervix_lint,
                    expect(
                        nervix::clamped_arithmetic,
                        reason = "the final u64 usage ceiling caps this sum, so intermediate \
                                  saturation preserves the exact capped allowance"
                    )
                )]
                let capped = allowance.saturating_add(additional);
                allowance = capped;
                ceiling = ceiling.max(affected.usage);
            }
        }
        Ok(Quota::Bounded {
            value: allowance.min(ceiling),
        })
    }
}

impl AffectedQuota {
    /// The part newly protected by this reduction, excluding earlier transitions' grants.
    pub fn additional_allowance(&self) -> Result<u64, Report<ImpactError>> {
        let Quota::Bounded { value: target } = self.target else {
            return Err(Report::new(ImpactError::Allowance));
        };
        let previous = match self.previous {
            Quota::Unlimited => self.usage,
            Quota::Bounded { value } => value.min(self.usage),
        };
        match previous.checked_sub(target) {
            Some(amount) if amount > 0 => Ok(amount),
            _ => Err(Report::new(ImpactError::Allowance)),
        }
    }
}

impl AffectedCapability {
    /// Whether the catalog declares this capability with a removal that affects existing use, the
    /// only capability a transition keeps.
    pub fn is_kept_by_its_catalog_entry(&self) -> bool {
        let Some(definition) = Catalog::definition(&self.condition) else {
            return false;
        };
        matches!(
            definition.shape,
            ConditionShape::Capability {
                affects_existing: true
            }
        )
    }
}

impl AffectedConditions {
    /// Checks the entries a committed transition holds: at least one, each a reduced quota whose
    /// additional allowance fits, or a capability its catalog entry keeps, each named once.
    pub fn check_entries(&self) -> Result<(), Report<ImpactError>> {
        if self.is_empty() {
            return Err(Report::new(ImpactError::NothingKept));
        }
        match self {
            Self::Quotas(quotas) => {
                for affected in quotas {
                    affected.additional_allowance()?;
                }
            }
            Self::Capabilities(capabilities) => {
                let mut named = BTreeSet::new();
                for affected in capabilities {
                    if !affected.is_kept_by_its_catalog_entry()
                        || !named.insert(affected.condition.as_str())
                    {
                        return Err(Report::new(ImpactError::Capability));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ImpactError {
    #[error("impact assessment requires complete current usage conditions")]
    Conditions,
    #[error("transition grace must be bounded")]
    UnboundedGrace,
    #[error("the grace deadline exceeds the supported UTC range")]
    Deadline,
    #[error("the transition identity exceeds its encoding bound")]
    Encoding,
    #[error("a transition's additional allowance is invalid or exceeds its numeric bound")]
    Allowance,
    #[error("a transition keeps no condition")]
    NothingKept,
    #[error(
        "a transition keeps a capability whose removal affects no existing use, or names one twice"
    )]
    Capability,
}

/// Existing grants are retained by the caller. Only the newly affected amount below the previous
/// target receives a new deadline, and only a capability the conditions in force enable and the
/// target disables is newly removed. The quota entries of one change form one transition and the
/// removed capabilities another, each with its own grace. Repeating a decision revision yields no
/// transition; a tick or release may change the target without inventing another signed
/// conditions revision.
pub fn assess_impact(
    current: EffectiveUsage<'_>,
    target: ImpactTarget<'_>,
    usage: &UsageSnapshot,
    policy: TransitionPolicy,
    context: ImpactContext,
    limit: NonZeroUsize,
) -> Result<Vec<Transition>, Report<ImpactError>> {
    let ImpactTarget::Usage(target) = target else {
        return Ok(Vec::new());
    };
    if context.from_conditions_revision == context.to_conditions_revision
        && matches!(context.trigger, TransitionTrigger::Decision { .. })
    {
        return Ok(Vec::new());
    }
    let mut transitions = Vec::new();
    let quotas = reduced_quotas(&current, target, usage, &context)?;
    if !quotas.is_empty() {
        let affected = AffectedConditions::Quotas(quotas);
        transitions.push(transition(&context, policy, affected, limit)?);
    }
    let capabilities = removed_capabilities(current.conditions, target)?;
    if !capabilities.is_empty() {
        let affected = AffectedConditions::Capabilities(capabilities);
        transitions.push(transition(&context, policy, affected, limit)?);
    }
    Ok(transitions)
}

/// The cluster quotas the target reduces below both the effective allowance and the previous
/// target while usage exceeds it, each with its newly affected amount.
fn reduced_quotas(
    current: &EffectiveUsage<'_>,
    target: &UsageConditions,
    usage: &UsageSnapshot,
    context: &ImpactContext,
) -> Result<Vec<AffectedQuota>, Report<ImpactError>> {
    let mut affected = Vec::new();
    for (condition, &usage) in &usage.quotas {
        let effective = current.quota(condition, context.started_at)?;
        let previous = current
            .conditions
            .quota(condition)
            .change_context(ImpactError::Conditions)?;
        let target = target
            .quota(condition)
            .change_context(ImpactError::Conditions)?;
        if target.is_reduction_from(effective)
            && target.is_reduction_from(previous)
            && !target.admits(usage)
        {
            let entry = AffectedQuota {
                condition: condition.clone(),
                previous,
                target,
                usage,
            };
            entry.additional_allowance()?;
            affected.push(entry);
        }
    }
    Ok(affected)
}

/// The catalog capabilities whose removal affects existing use that the conditions in force enable
/// and the target disables or leaves out. One the conditions in force already disable, such as one
/// still under an earlier removal's grace, is not removed again.
fn removed_capabilities(
    previous: &UsageConditions,
    target: &UsageConditions,
) -> Result<Vec<AffectedCapability>, Report<ImpactError>> {
    let mut removed = Vec::new();
    for definition in CATALOG {
        let ConditionShape::Capability {
            affects_existing: true,
        } = definition.shape
        else {
            continue;
        };
        let before = previous
            .capability(definition.name)
            .change_context(ImpactError::Conditions)?;
        let after = target
            .capability(definition.name)
            .change_context(ImpactError::Conditions)?;
        if before == Capability::Enabled && after == Capability::Disabled {
            removed.push(AffectedCapability {
                condition: definition.name.to_owned(),
            });
        }
    }
    Ok(removed)
}

/// The transition that keeps `affected` from the context's start until its kind's grace ends, with
/// an identity derived from its complete replicated inputs.
fn transition(
    context: &ImpactContext,
    policy: TransitionPolicy,
    affected: AffectedConditions,
    limit: NonZeroUsize,
) -> Result<Transition, Report<ImpactError>> {
    let seconds =
        i64::try_from(policy.grace_seconds(&affected)).change_context(ImpactError::Deadline)?;
    let Some(grace) = TimeDelta::try_seconds(seconds) else {
        return Err(Report::new(ImpactError::Deadline));
    };
    let Some(deadline) = context.started_at.checked_add_signed(grace) else {
        return Err(Report::new(ImpactError::Deadline));
    };
    #[derive(Serialize)]
    struct TransitionIdentity<'a> {
        context: &'a ImpactContext,
        deadline: DateTime<Utc>,
        affected: &'a AffectedConditions,
    }
    let identity = TransitionIdentity {
        context,
        deadline,
        affected: &affected,
    };
    let bytes = encode_json(&identity, limit).change_context(ImpactError::Encoding)?;
    let digest = nervix_crypto::digest::sha256(&bytes);
    let uuid_bytes = digest[..16]
        .try_into()
        .assured("a SHA-256 digest contains at least sixteen bytes");
    // UUIDv8 reserves application-defined identity bits. Identical committed inputs on every
    // node yield the same transition; neither randomness nor a physical clock is consulted.
    let transition_id = Uuid::new_v8(uuid_bytes);
    Ok(Transition {
        transition_id,
        from_conditions_revision: context.from_conditions_revision,
        to_conditions_revision: context.to_conditions_revision,
        started_at: context.started_at,
        deadline,
        trigger: context.trigger.clone(),
        reason: context.reason,
        affected,
    })
}
