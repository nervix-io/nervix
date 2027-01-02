//! Deterministic condition-resolution and incremental-grant evidence.

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{conditions::*, documents::*, impact::*, test_fixture::*};

/// A second cluster quota name no catalog declares, so one reduction can affect two quotas.
pub const SECOND_FIXTURE_QUOTA: &str = "fixture.second_quota";

/// Usage conditions with the free policy's capabilities and the two fixture cluster quotas.
pub fn usage(first: Quota, second: Quota) -> UsageConditions {
    let mut usage = FREE_POLICY.usage();
    usage
        .quotas
        .insert(FIXTURE_QUOTA.to_owned(), ConditionValue::Known(first));
    usage.quotas.insert(
        SECOND_FIXTURE_QUOTA.to_owned(),
        ConditionValue::Known(second),
    );
    usage
}

/// The committed usage of the two fixture cluster quotas.
pub fn counts(first: u64, second: u64) -> UsageSnapshot {
    UsageSnapshot {
        quotas: [
            (FIXTURE_QUOTA.to_owned(), first),
            (SECOND_FIXTURE_QUOTA.to_owned(), second),
        ]
        .into(),
    }
}

pub fn context(from: u64, to: u64, started: i64) -> ImpactContext {
    ImpactContext {
        from_conditions_revision: from,
        to_conditions_revision: to,
        started_at: at(started),
        trigger: TransitionTrigger::Decision {
            decision_id: id(100),
        },
        reason: TransitionReason::PlanChanged,
    }
}

pub fn policy() -> TransitionPolicy {
    TransitionPolicy {
        quota_reduction_grace_seconds: 100,
        capability_removal_grace_seconds: 50,
    }
}

#[test]
fn resolution_overrides_every_map_and_derives_status_without_a_clock() {
    let mut plan = plan();
    plan.usage.capabilities.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    let mut overrides = empty_conditions();
    overrides.usage.capabilities.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Known(Capability::Disabled),
    );
    overrides.operating.quotas.insert(
        PERSISTENT_ACTIVATIONS.to_owned(),
        ConditionValue::Known(Quota::Unlimited),
    );
    let active = plan
        .resolve(&overrides, resolution_facts(), limits().bytes)
        .assured("complete plan and partial overrides");
    assert_eq!(active.status(), DecisionStatus::Active);
    assert_eq!(
        active
            .values()
            .usage
            .capability(LICENSING_DUMMY)
            .assured("resolved capability"),
        Capability::Disabled
    );
    assert_eq!(
        active.values().operating.quotas[PERSISTENT_ACTIVATIONS],
        ConditionValue::Known(Quota::Unlimited)
    );
    assert_eq!(
        active.conditions_digest(),
        &active
            .values()
            .digest(limits().bytes)
            .assured("same canonical digest")
    );
    let mut facts = resolution_facts();
    for (activation_status, expected) in [
        (ActivationStatus::Released, DecisionStatus::Released),
        (ActivationStatus::Revoked, DecisionStatus::Revoked),
        (ActivationStatus::Transferred, DecisionStatus::Transferred),
    ] {
        facts.activation_status = activation_status;
        let resolved = plan
            .resolve(&overrides, facts, limits().bytes)
            .assured("terminal activation has free usage");
        assert_eq!(resolved.status(), expected);
        assert_eq!(resolved.values().usage, FREE_POLICY.usage());
        assert_eq!(resolved.values().operating, active.values().operating);
    }
    facts = resolution_facts();
    for (license_status, expected) in [
        (LicenseStatus::Suspended, DecisionStatus::Suspended),
        (LicenseStatus::Revoked, DecisionStatus::Revoked),
    ] {
        facts.license_status = license_status;
        assert_eq!(
            plan.resolve(&overrides, facts, limits().bytes)
                .assured("nonactive license")
                .status(),
            expected
        );
    }
    facts = resolution_facts();
    facts.at = facts.term_ends_at;
    assert_eq!(
        plan.resolve(&overrides, facts, limits().bytes)
            .assured("term boundary")
            .status(),
        DecisionStatus::TermEnded
    );
    facts.lifetime = ActivationLifetime::Ephemeral {
        expires_at: facts.at,
    };
    let expired = plan
        .resolve(&overrides, facts, limits().bytes)
        .assured("ephemeral stop takes precedence");
    assert_eq!(expired.status(), DecisionStatus::Expired);
    assert!(expired.values().usage.quotas.is_empty());
    assert!(expired.values().usage.capabilities.is_empty());
}

#[test]
fn resolver_refuses_missing_unknown_misplaced_and_inconsistent_values() {
    let plan = plan();
    let mut overrides = empty_conditions();
    overrides.operating.durations.insert(
        OFFLINE_ALLOWANCE.to_owned(),
        ConditionValue::Known(ConditionDuration::Bounded { seconds: 179 }),
    );
    assert!(
        plan.resolve(&overrides, resolution_facts(), limits().bytes)
            .is_err()
    );
    overrides.operating.durations.insert(
        OFFLINE_ALLOWANCE.to_owned(),
        ConditionValue::Known(ConditionDuration::Bounded { seconds: 180 }),
    );
    assert!(
        plan.resolve(&overrides, resolution_facts(), limits().bytes)
            .is_ok()
    );
    overrides.usage.quotas.insert(
        "unknown.quota".to_owned(),
        ConditionValue::Known(Quota::Unlimited),
    );
    assert!(
        plan.resolve(&overrides, resolution_facts(), limits().bytes)
            .is_err()
    );
    let mut incomplete = plan.clone();
    incomplete.operating.sets.clear();
    assert!(
        incomplete
            .resolve(&empty_conditions(), resolution_facts(), limits().bytes)
            .is_err()
    );
    let mut misplaced = plan.clone();
    misplaced.usage.quotas.insert(
        PERSISTENT_ACTIVATIONS.to_owned(),
        ConditionValue::Known(Quota::Unlimited),
    );
    assert!(Catalog::validate(&misplaced, true, false, false).is_err());
    let mut facts = resolution_facts();
    facts.at = at(-4_000);
    assert!(
        plan.resolve(&empty_conditions(), facts, limits().bytes)
            .is_err()
    );
}

#[test]
fn licensing_dummy_is_a_cluster_capability_a_complete_plan_may_leave_out() {
    assert_eq!(
        FREE_POLICY.usage().capabilities.get(LICENSING_DUMMY),
        Some(&ConditionValue::Known(Capability::Disabled))
    );
    let plan = plan();
    let mut missing = plan.clone();
    missing.usage.capabilities.clear();
    assert_eq!(
        Catalog::validate(&missing, true, false, false).assured("a plan may leave it out"),
        0
    );
    assert_eq!(
        missing
            .usage
            .capability(LICENSING_DUMMY)
            .assured("an absent capability has a state"),
        Capability::Disabled
    );
    let left_out = missing
        .resolve(&empty_conditions(), resolution_facts(), limits().bytes)
        .assured("a plan without the capability resolves");
    assert_eq!(
        left_out.values().usage.capabilities.get(LICENSING_DUMMY),
        None,
        "resolution signs what the plan lists"
    );
    let mut unknown = plan.clone();
    unknown.usage.capabilities.insert(
        "licensing.unreleased".to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    assert!(
        matches!(
            Catalog::validate(&unknown, true, false, false)
                .err()
                .assured("a plan names only known capabilities")
                .current_context(),
            ConditionError::Unknown { name } if name == "licensing.unreleased"
        ),
        "the service refuses a capability it does not know"
    );
    assert_eq!(
        Catalog::validate(&unknown, true, true, false).assured("a receiver ignores it"),
        1
    );
    let mut overrides = empty_conditions();
    overrides.usage.capabilities.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    let resolved = plan
        .resolve(&overrides, resolution_facts(), limits().bytes)
        .assured("a complete plan with a valid capability override resolves");
    assert_eq!(
        resolved.values().usage.capabilities.get(LICENSING_DUMMY),
        Some(&ConditionValue::Known(Capability::Enabled))
    );
    let mut misplaced = plan.clone();
    misplaced.usage.quotas.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Known(Quota::Unlimited),
    );
    assert!(Catalog::validate(&misplaced, true, false, false).is_err());
    let mut extension = plan.clone();
    extension.usage.capabilities.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Extension(serde_json::json!({"state": "enabled"})),
    );
    assert!(
        Catalog::validate(&extension, true, true, false).is_err(),
        "a known name never accepts an extension value"
    );
    assert!(extension.usage.capability(LICENSING_DUMMY).is_err());
}

#[test]
fn further_reductions_protect_only_new_amounts_and_keep_each_deadline() {
    let unlimited = usage(Quota::Unlimited, Quota::Unlimited);
    let four = usage(Quota::Bounded { value: 4 }, Quota::Unlimited);
    let three = usage(Quota::Bounded { value: 3 }, Quota::Unlimited);
    let first = assess_impact(
        EffectiveUsage {
            conditions: &unlimited,
            transitions: &[],
        },
        ImpactTarget::Usage(&four),
        &counts(7, 0),
        policy(),
        context(1, 2, 0),
        limits().bytes,
    )
    .assured("first reduction");
    assert_eq!(first.len(), 1);
    assert_eq!(
        quota_entries(&first[0])[0]
            .additional_allowance()
            .assured("first grant amount"),
        3
    );
    let second = assess_impact(
        EffectiveUsage {
            conditions: &four,
            transitions: &first,
        },
        ImpactTarget::Usage(&three),
        &counts(7, 0),
        policy(),
        context(2, 3, 10),
        limits().bytes,
    )
    .assured("further reduction");
    assert_eq!(
        quota_entries(&second[0])[0]
            .additional_allowance()
            .assured("only newly affected amount"),
        1
    );
    assert_eq!(first[0].deadline, at(100));
    assert_eq!(second[0].deadline, at(110));
    let grants = [first[0].clone(), second[0].clone()];
    let current = EffectiveUsage {
        conditions: &three,
        transitions: &grants,
    };
    assert_eq!(
        current
            .quota(FIXTURE_QUOTA, at(99))
            .assured("both grants active"),
        Quota::Bounded { value: 7 }
    );
    assert_eq!(
        current
            .quota(FIXTURE_QUOTA, at(100))
            .assured("earlier amount expired"),
        Quota::Bounded { value: 4 }
    );
    assert_eq!(
        current
            .quota(FIXTURE_QUOTA, at(110))
            .assured("all grace expired"),
        Quota::Bounded { value: 3 }
    );
    assert!(
        assess_impact(
            current,
            ImpactTarget::Usage(&three),
            &counts(7, 0),
            policy(),
            context(3, 3, 20),
            limits().bytes
        )
        .assured("refresh cannot restart grace")
        .is_empty()
    );
}

#[test]
fn improvements_safe_reductions_expiry_and_deadline_overflow_are_explicit() {
    let unlimited = usage(Quota::Unlimited, Quota::Unlimited);
    let bounded = usage(Quota::Bounded { value: 2 }, Quota::Bounded { value: 3 });
    assert!(
        assess_impact(
            EffectiveUsage {
                conditions: &unlimited,
                transitions: &[]
            },
            ImpactTarget::Usage(&bounded),
            &counts(2, 3),
            policy(),
            context(1, 2, 0),
            limits().bytes
        )
        .assured("usage fits")
        .is_empty()
    );
    assert!(
        assess_impact(
            EffectiveUsage {
                conditions: &bounded,
                transitions: &[]
            },
            ImpactTarget::Usage(&unlimited),
            &counts(2, 3),
            policy(),
            context(1, 2, 0),
            limits().bytes
        )
        .assured("improvement")
        .is_empty()
    );
    assert!(
        assess_impact(
            EffectiveUsage {
                conditions: &unlimited,
                transitions: &[]
            },
            ImpactTarget::Expired,
            &counts(2, 3),
            policy(),
            context(1, 2, 0),
            limits().bytes
        )
        .assured("expiry is firm")
        .is_empty()
    );
    let mut overflow = policy();
    overflow.quota_reduction_grace_seconds = u64::MAX;
    assert!(
        assess_impact(
            EffectiveUsage {
                conditions: &unlimited,
                transitions: &[]
            },
            ImpactTarget::Usage(&bounded),
            &counts(3, 4),
            overflow,
            context(1, 2, 0),
            limits().bytes
        )
        .is_err()
    );
    let transition = assess_impact(
        EffectiveUsage {
            conditions: &unlimited,
            transitions: &[],
        },
        ImpactTarget::Usage(&bounded),
        &counts(3, 4),
        policy(),
        context(1, 2, 0),
        limits().bytes,
    )
    .assured("both affected quotas share one deadline")
    .pop()
    .assured("one quota transition");
    assert_eq!(quota_entries(&transition).len(), 2);
    round_trip(&transition);
}

#[test]
fn tick_and_release_assess_a_reduction_without_inventing_a_conditions_revision() {
    let current = usage(Quota::Unlimited, Quota::Unlimited);
    let target = usage(Quota::Bounded { value: 1 }, Quota::Unlimited);
    for trigger in [
        crate::documents::TransitionTrigger::Tick {
            decision_id: crate::test_fixture::id(71),
        },
        crate::documents::TransitionTrigger::Release {
            request_id: crate::test_fixture::id(72),
        },
    ] {
        let mut change = context(7, 7, 10);
        change.trigger = trigger.clone();
        let transitions = assess_impact(
            EffectiveUsage {
                conditions: &current,
                transitions: &[],
            },
            ImpactTarget::Usage(&target),
            &counts(2, 0),
            policy(),
            change,
            limits().bytes,
        )
        .assured("the bounded committed trigger has a representable grace deadline");
        assert_eq!(transitions.len(), 1, "missing transition for {trigger:?}");
        let transition = &transitions[0];
        assert_eq!(transition.from_conditions_revision, 7);
        assert_eq!(transition.to_conditions_revision, 7);
        assert_eq!(transition.trigger, trigger);
        assert_eq!(transition.started_at, at(10));
        assert_eq!(transition.deadline, at(110));
        assert_eq!(quota_entries(transition)[0].usage, 2);
    }
}

#[test]
fn overlapping_transitions_cap_full_width_allowances_without_overflow() {
    let unlimited = usage(Quota::Unlimited, Quota::Unlimited);
    let target = usage(Quota::Bounded { value: 1 }, Quota::Unlimited);
    let mut transitions = assess_impact(
        EffectiveUsage {
            conditions: &unlimited,
            transitions: &[],
        },
        ImpactTarget::Usage(&target),
        &counts(u64::MAX, 0),
        policy(),
        context(1, 2, 0),
        limits().bytes,
    )
    .assured("the full-width bounded reduction has a finite deadline");
    let mut second = transitions[0].clone();
    second.transition_id = id(73);
    second.deadline = at(200);
    transitions.push(second);
    let effective = EffectiveUsage {
        conditions: &target,
        transitions: &transitions,
    };
    assert_eq!(
        effective
            .quota(FIXTURE_QUOTA, at(99))
            .assured("a capped grant sum fits u64"),
        Quota::Bounded { value: u64::MAX }
    );
    assert_eq!(
        effective
            .quota(FIXTURE_QUOTA, at(100))
            .assured("one full-width grant remains"),
        Quota::Bounded { value: u64::MAX }
    );
    assert_eq!(
        effective
            .quota(FIXTURE_QUOTA, at(200))
            .assured("both deadlines remove their allowances"),
        Quota::Bounded { value: 1 }
    );
}

#[test]
fn transition_policy_comes_from_complete_bounded_signed_operating_values() {
    let mut operating = plan().operating;
    let policy = TransitionPolicy::from_operating(&operating).assured("signed bounded durations");
    assert_eq!(policy.quota_reduction_grace_seconds, 900);
    assert_eq!(policy.capability_removal_grace_seconds, 300);
    operating.durations.insert(
        QUOTA_GRACE.to_owned(),
        ConditionValue::Known(ConditionDuration::Unbounded),
    );
    assert!(TransitionPolicy::from_operating(&operating).is_err());
    operating.durations.remove(QUOTA_GRACE);
    assert!(TransitionPolicy::from_operating(&operating).is_err());
}

#[test]
fn organization_suspension_uses_free_usage_with_an_active_license() {
    let mut plan = plan();
    plan.usage.capabilities.insert(
        LICENSING_DUMMY.to_owned(),
        ConditionValue::Known(Capability::Enabled),
    );
    let mut facts = resolution_facts();
    facts.organization_status = OrganizationStatus::Suspended;
    let resolved = plan
        .resolve(&empty_conditions(), facts, limits().bytes)
        .assured("suspended organization still has a resolved relationship policy");
    assert_eq!(resolved.status(), DecisionStatus::Suspended);
    assert_eq!(resolved.values().usage, FREE_POLICY.usage());
    assert_eq!(resolved.values().operating, plan.operating);
}

/// Usage conditions with the free policy's quotas and the named capabilities enabled.
fn enabling(names: &[&str]) -> UsageConditions {
    let mut usage = usage(Quota::Unlimited, Quota::Unlimited);
    for name in names {
        usage.capabilities.insert(
            (*name).to_owned(),
            ConditionValue::Known(Capability::Enabled),
        );
    }
    usage
}

fn assess(
    previous: &UsageConditions,
    target: &UsageConditions,
    held: &[Transition],
    usage: &UsageSnapshot,
    change: ImpactContext,
) -> Vec<Transition> {
    assess_impact(
        EffectiveUsage {
            conditions: previous,
            transitions: held,
        },
        ImpactTarget::Usage(target),
        usage,
        policy(),
        change,
        limits().bytes,
    )
    .assured("bounded fixture conditions have representable graces")
}

fn removed(names: &[&str]) -> AffectedConditions {
    AffectedConditions::Capabilities(
        names
            .iter()
            .map(|name| AffectedCapability {
                condition: (*name).to_owned(),
            })
            .collect(),
    )
}

#[test]
fn removing_an_enabled_capability_whose_removal_affects_existing_use_keeps_it_for_its_grace() {
    let previous = enabling(&[LICENSING_DUMMY, STORAGE_ENCRYPTION]);
    let target = enabling(&[]);
    let transitions = assess(&previous, &target, &[], &counts(0, 0), context(1, 2, 10));
    assert_eq!(transitions.len(), 1);
    let transition = &transitions[0];
    assert_eq!(
        transition.affected,
        removed(&[STORAGE_ENCRYPTION]),
        "licensing.dummy's removal affects no existing use, so it is not kept"
    );
    assert_eq!(transition.started_at, at(10));
    assert_eq!(
        transition.deadline,
        at(60),
        "the capability removal grace, not the quota reduction grace, sets the deadline"
    );
    assert_eq!(transition.reason, TransitionReason::PlanChanged);
    round_trip(transition);
    assert_eq!(
        assess(&previous, &target, &[], &counts(0, 0), context(1, 2, 10)),
        transitions,
        "the same replicated inputs give the same transition and identity"
    );
    let mut zero = policy();
    zero.capability_removal_grace_seconds = 0;
    let immediate = assess_impact(
        EffectiveUsage {
            conditions: &previous,
            transitions: &[],
        },
        ImpactTarget::Usage(&target),
        &counts(0, 0),
        zero,
        context(1, 2, 10),
        limits().bytes,
    )
    .assured("a zero grace is representable");
    assert_eq!(immediate.len(), 1);
    assert_eq!(
        immediate[0].deadline, immediate[0].started_at,
        "a zero grace keeps nothing past its start"
    );
}

#[test]
fn a_change_that_reduces_a_quota_and_removes_a_capability_starts_one_transition_of_each_kind() {
    let previous = enabling(&[STORAGE_ENCRYPTION]);
    let target = usage(Quota::Bounded { value: 4 }, Quota::Unlimited);
    let transitions = assess(&previous, &target, &[], &counts(7, 0), context(1, 2, 10));
    assert_eq!(transitions.len(), 2);
    let [quotas, capabilities] = &transitions[..] else {
        panic!("one transition of each kind: {transitions:?}");
    };
    assert_eq!(quota_entries(quotas).len(), 1);
    assert_eq!(quotas.deadline, at(110));
    assert_eq!(capabilities.affected, removed(&[STORAGE_ENCRYPTION]));
    assert_eq!(capabilities.deadline, at(60));
    assert_eq!(quotas.started_at, capabilities.started_at);
    assert_eq!(quotas.trigger, capabilities.trigger);
    assert_ne!(
        quotas.transition_id, capabilities.transition_id,
        "each kind's transition has its own identity"
    );
    let with_both = EffectiveUsage {
        conditions: &target,
        transitions: &transitions,
    }
    .quota(FIXTURE_QUOTA, quotas.started_at)
    .assured("the fixture quota resolves");
    let with_the_quota_transition = EffectiveUsage {
        conditions: &target,
        transitions: std::slice::from_ref(quotas),
    }
    .quota(FIXTURE_QUOTA, quotas.started_at)
    .assured("the fixture quota resolves");
    assert_eq!(
        with_both, with_the_quota_transition,
        "a capability transition never changes a quota's effective allowance"
    );
    assert_eq!(with_both, Quota::Bounded { value: 7 });
}

#[test]
fn only_a_capability_the_conditions_in_force_enable_and_the_target_takes_away_is_removed() {
    let enabled = enabling(&[STORAGE_ENCRYPTION]);
    let disabled = enabling(&[]);
    let mut left_out = enabling(&[]);
    left_out.capabilities.remove(STORAGE_ENCRYPTION);
    assert!(
        assess(&disabled, &disabled, &[], &counts(0, 0), context(1, 2, 0)).is_empty(),
        "a capability already disabled, such as one under an earlier grace, is not removed again"
    );
    assert!(
        assess(&enabled, &enabled, &[], &counts(0, 0), context(1, 2, 0)).is_empty(),
        "a target that keeps the capability enabled removes nothing"
    );
    assert!(
        assess(&disabled, &enabled, &[], &counts(0, 0), context(1, 2, 0)).is_empty(),
        "enabling a capability is an improvement"
    );
    assert_eq!(
        assess(&enabled, &left_out, &[], &counts(0, 0), context(1, 2, 0))[0].affected,
        removed(&[STORAGE_ENCRYPTION]),
        "a capability the target leaves out is disabled"
    );
    assert!(
        assess(&enabled, &disabled, &[], &counts(0, 0), context(2, 2, 0)).is_empty(),
        "a repeated decision revision changes no transition"
    );
    let expired = assess_impact(
        EffectiveUsage {
            conditions: &enabled,
            transitions: &[],
        },
        ImpactTarget::Expired,
        &counts(0, 0),
        policy(),
        context(1, 2, 0),
        limits().bytes,
    )
    .assured("expiry assesses nothing");
    assert!(
        expired.is_empty(),
        "an expired activation receives no grace"
    );
    for trigger in [
        TransitionTrigger::Tick {
            decision_id: id(71),
        },
        TransitionTrigger::Release { request_id: id(72) },
    ] {
        let mut change = context(7, 7, 10);
        change.trigger = trigger.clone();
        let transitions = assess(&enabled, &disabled, &[], &counts(0, 0), change);
        assert_eq!(transitions.len(), 1, "missing transition for {trigger:?}");
        assert_eq!(transitions[0].trigger, trigger);
        assert_eq!(transitions[0].deadline, at(60));
    }
}

#[test]
fn a_transition_carries_its_kind_in_the_shape_of_its_entries() {
    let quota = fixture_transition(TransitionTrigger::Decision {
        decision_id: id(100),
    });
    assert_eq!(
        serde_json::to_value(&quota.affected).assured("complete quota entries"),
        serde_json::json!([{
            "condition": FIXTURE_QUOTA,
            "previous": {"kind": "unlimited"},
            "target": {"kind": "bounded", "value": 3},
            "usage": 7,
        }]),
        "a quota entry keeps its signed shape"
    );
    let capability = capability_transition(TransitionTrigger::Decision {
        decision_id: id(100),
    });
    assert_eq!(
        serde_json::to_value(&capability.affected).assured("complete capability entries"),
        serde_json::json!([{"condition": STORAGE_ENCRYPTION}]),
        "a removed capability names only its condition"
    );
    round_trip(&quota);
    round_trip(&capability);
    for refused in [
        serde_json::json!([
            {"condition": STORAGE_ENCRYPTION},
            {
                "condition": FIXTURE_QUOTA,
                "previous": {"kind": "unlimited"},
                "target": {"kind": "bounded", "value": 3},
                "usage": 7,
            },
        ]),
        serde_json::json!([{"condition": STORAGE_ENCRYPTION, "state": "disabled"}]),
        serde_json::json!({"condition": STORAGE_ENCRYPTION}),
    ] {
        assert!(
            serde_json::from_value::<AffectedConditions>(refused.clone()).is_err(),
            "{refused} is not a list of entries of one kind"
        );
    }
}

#[test]
fn committed_entries_keep_only_conditions_their_catalog_entry_protects() {
    assert!(removed(&[STORAGE_ENCRYPTION]).check_entries().is_ok());
    assert!(
        quota_entries(&fixture_transition(TransitionTrigger::Tick {
            decision_id: id(1)
        }))
        .iter()
        .all(|entry| entry.additional_allowance().is_ok())
    );
    for (refused, why) in [
        (removed(&[]), "a transition keeps at least one condition"),
        (
            AffectedConditions::Quotas(Vec::new()),
            "a transition keeps at least one condition",
        ),
        (
            removed(&[LICENSING_DUMMY]),
            "licensing.dummy's removal affects no existing use",
        ),
        (
            removed(&["storage.unreleased"]),
            "a transition keeps no capability the catalog does not declare",
        ),
        (
            removed(&[STORAGE_ENCRYPTION, STORAGE_ENCRYPTION]),
            "a transition names a capability once",
        ),
    ] {
        assert!(refused.check_entries().is_err(), "{why}");
    }
}

#[test]
fn the_catalog_declares_storage_encryption_a_capability_whose_removal_affects_existing_use() {
    let definition =
        Catalog::definition(STORAGE_ENCRYPTION).assured("the catalog declares storage.encryption");
    assert_eq!(
        definition.shape,
        ConditionShape::Capability {
            affects_existing: true
        }
    );
    assert_eq!(definition.scope(), Scope::Cluster);
    assert_eq!(
        Catalog::definition(LICENSING_DUMMY)
            .assured("the catalog declares licensing.dummy")
            .shape,
        ConditionShape::Capability {
            affects_existing: false
        }
    );
    assert_eq!(
        FREE_POLICY
            .usage()
            .capability(STORAGE_ENCRYPTION)
            .assured("the free policy lists every capability"),
        Capability::Disabled,
        "the free policy grants no encryption permission"
    );
    assert!(
        Catalog::validate(&plan(), true, false, false).is_ok(),
        "a plan that leaves storage.encryption out stays complete"
    );
}

/// `storage.encryption` and its four external key providers, in catalog order.
const STORAGE_CAPABILITIES: [&str; 5] = [
    STORAGE_ENCRYPTION,
    STORAGE_ENCRYPTION_VAULT,
    STORAGE_ENCRYPTION_AWS_KMS,
    STORAGE_ENCRYPTION_GOOGLE_KMS,
    STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
];

#[test]
fn the_catalog_declares_each_external_key_provider_a_cluster_capability_of_its_own() {
    for name in &STORAGE_CAPABILITIES[1..] {
        let definition =
            Catalog::definition(name).assured("the catalog declares every external key provider");
        assert_eq!(
            definition.shape,
            ConditionShape::Capability {
                affects_existing: true
            },
            "removing {name} affects its existing use"
        );
        assert_eq!(
            definition.scope(),
            Scope::Cluster,
            "{name} is a cluster grant"
        );
        assert_eq!(
            FREE_POLICY
                .usage()
                .capability(name)
                .assured("the free policy lists every capability"),
            Capability::Disabled,
            "the free policy grants no external key provider"
        );
        let mut without = plan();
        without.usage.capabilities.remove(*name);
        assert!(
            Catalog::validate(&without, true, false, false).is_ok(),
            "a plan that leaves {name} out stays complete"
        );
        assert_eq!(
            without
                .usage
                .capability(name)
                .assured("an absent capability resolves"),
            Capability::Disabled,
            "a decision that leaves {name} out disables it"
        );
    }
    let mut every = plan();
    for name in STORAGE_CAPABILITIES {
        every
            .usage
            .capabilities
            .insert(name.to_owned(), ConditionValue::Known(Capability::Enabled));
    }
    assert!(
        Catalog::validate(&every, true, false, false).is_ok(),
        "a plan may enable storage.encryption and every provider together"
    );
}

#[test]
fn one_change_that_removes_several_storage_capabilities_keeps_them_under_one_transition() {
    let previous = enabling(&STORAGE_CAPABILITIES);
    let target = enabling(&[STORAGE_ENCRYPTION, STORAGE_ENCRYPTION_AWS_KMS]);
    let transitions = assess(&previous, &target, &[], &counts(0, 0), context(1, 2, 10));
    let [transition] = transitions.as_slice() else {
        panic!("one transition keeps every removed provider: {transitions:?}");
    };
    assert_eq!(
        transition.affected,
        removed(&[
            STORAGE_ENCRYPTION_VAULT,
            STORAGE_ENCRYPTION_GOOGLE_KMS,
            STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
        ]),
        "the removed providers in catalog order, and none the target keeps"
    );
    assert_eq!(transition.started_at, at(10));
    assert_eq!(transition.deadline, at(60));
    assert!(transition.affected.check_entries().is_ok());
    round_trip(transition);
}

#[test]
fn every_combination_of_storage_capability_states_removes_exactly_what_it_takes_away() {
    let state = |mask: usize, index: usize| {
        if (mask >> index) & 1 == 1 {
            Capability::Enabled
        } else {
            Capability::Disabled
        }
    };
    for before in 0..32 {
        for after in 0..32 {
            let mut previous = enabling(&[]);
            let mut target = enabling(&[]);
            let mut expected = Vec::new();
            for (index, name) in STORAGE_CAPABILITIES.into_iter().enumerate() {
                previous
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Known(state(before, index)));
                target
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Known(state(after, index)));
                if state(before, index) == Capability::Enabled
                    && state(after, index) == Capability::Disabled
                {
                    expected.push(name);
                }
            }
            let transitions = assess(&previous, &target, &[], &counts(0, 0), context(1, 2, 0));
            if expected.is_empty() {
                assert!(
                    transitions.is_empty(),
                    "{before:05b} to {after:05b} removes nothing"
                );
            } else {
                let [transition] = transitions.as_slice() else {
                    panic!("{before:05b} to {after:05b} starts one transition: {transitions:?}");
                };
                assert_eq!(
                    transition.affected,
                    removed(&expected),
                    "{before:05b} to {after:05b}"
                );
                assert_eq!(transition.deadline, at(50));
            }
        }
    }
}

#[test]
fn a_later_removal_starts_its_own_transition_and_never_removes_a_provider_already_under_grace() {
    let all = enabling(&STORAGE_CAPABILITIES);
    let without_vault = enabling(&[
        STORAGE_ENCRYPTION,
        STORAGE_ENCRYPTION_AWS_KMS,
        STORAGE_ENCRYPTION_GOOGLE_KMS,
        STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
    ]);
    let earlier = assess(&all, &without_vault, &[], &counts(0, 0), context(1, 2, 10));
    let [vault] = earlier.as_slice() else {
        panic!("one transition keeps vault: {earlier:?}");
    };
    assert_eq!(vault.affected, removed(&[STORAGE_ENCRYPTION_VAULT]));
    assert_eq!(vault.deadline, at(60));
    let only_aws = enabling(&[STORAGE_ENCRYPTION, STORAGE_ENCRYPTION_AWS_KMS]);
    let later = assess(
        &without_vault,
        &only_aws,
        std::slice::from_ref(vault),
        &counts(0, 0),
        context(2, 3, 30),
    );
    let [cloud] = later.as_slice() else {
        panic!("one transition keeps the cloud providers: {later:?}");
    };
    assert_eq!(
        cloud.affected,
        removed(&[
            STORAGE_ENCRYPTION_GOOGLE_KMS,
            STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
        ]),
        "vault, already disabled under its grace, is not removed again"
    );
    assert_eq!(cloud.started_at, at(30));
    assert_eq!(cloud.deadline, at(80));
    assert_ne!(cloud.transition_id, vault.transition_id);
    assert_eq!(
        vault.deadline,
        at(60),
        "the later removal leaves the earlier deadline where it was"
    );
}

/// `audit.log` and `audit.log.streaming`, in catalog order.
const AUDIT_CAPABILITIES: [&str; 2] = [AUDIT_LOG, AUDIT_LOG_STREAMING];

#[test]
fn the_catalog_declares_audit_log_and_streaming_as_independent_cluster_capabilities() {
    for name in AUDIT_CAPABILITIES {
        let definition =
            Catalog::definition(name).assured("the catalog declares both audit capabilities");
        assert_eq!(
            definition.shape,
            ConditionShape::Capability {
                affects_existing: true
            },
            "removing {name} affects existing use"
        );
        assert_eq!(
            definition.scope(),
            Scope::Cluster,
            "{name} is a cluster grant"
        );
        assert_eq!(
            FREE_POLICY
                .usage()
                .capability(name)
                .assured("the free policy lists every capability"),
            Capability::Disabled,
            "the free policy disables {name}"
        );
        let mut without = plan();
        without.usage.capabilities.remove(name);
        assert!(
            Catalog::validate(&without, true, false, false).is_ok(),
            "a plan that omits {name} stays complete"
        );
        assert_eq!(
            without
                .usage
                .capability(name)
                .assured("an omitted capability resolves"),
            Capability::Disabled,
            "omitting {name} disables it"
        );
        let mut misplaced = plan();
        misplaced
            .usage
            .quotas
            .insert(name.to_owned(), ConditionValue::Known(Quota::Unlimited));
        assert!(
            Catalog::validate(&misplaced, true, false, false).is_err(),
            "{name} is never accepted as a quota"
        );
        let mut extension = plan();
        extension.usage.capabilities.insert(
            name.to_owned(),
            ConditionValue::Extension(serde_json::json!({"state": "enabled"})),
        );
        assert!(
            Catalog::validate(&extension, true, true, false).is_err(),
            "a known audit capability never accepts an extension value"
        );
        assert!(extension.usage.capability(name).is_err());
    }
    let mut both = plan();
    for name in AUDIT_CAPABILITIES {
        both.usage
            .capabilities
            .insert(name.to_owned(), ConditionValue::Known(Capability::Enabled));
    }
    assert!(Catalog::validate(&both, true, false, false).is_ok());
    assert!(removed(&AUDIT_CAPABILITIES).check_entries().is_ok());
    assert!(
        removed(&[AUDIT_LOG, AUDIT_LOG]).check_entries().is_err(),
        "a transition names audit.log once"
    );
    assert!(
        removed(&[AUDIT_LOG_STREAMING, AUDIT_LOG_STREAMING])
            .check_entries()
            .is_err(),
        "a transition names audit.log.streaming once"
    );
}

#[test]
fn every_combination_of_audit_capability_states_removes_exactly_what_it_takes_away() {
    let state = |mask: usize, index: usize| {
        if (mask >> index) & 1 == 1 {
            Capability::Enabled
        } else {
            Capability::Disabled
        }
    };
    for before in 0..4 {
        for after in 0..4 {
            let mut previous = enabling(&[]);
            let mut target = enabling(&[]);
            let mut expected = Vec::new();
            for (index, name) in AUDIT_CAPABILITIES.into_iter().enumerate() {
                previous
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Known(state(before, index)));
                target
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Known(state(after, index)));
                if state(before, index) == Capability::Enabled
                    && state(after, index) == Capability::Disabled
                {
                    expected.push(name);
                }
            }
            let transitions = assess(&previous, &target, &[], &counts(0, 0), context(1, 2, 10));
            if expected.is_empty() {
                assert!(
                    transitions.is_empty(),
                    "{before:02b} to {after:02b} removes nothing"
                );
            } else {
                let [transition] = transitions.as_slice() else {
                    panic!("{before:02b} to {after:02b} starts one transition: {transitions:?}");
                };
                assert_eq!(
                    transition.affected,
                    removed(&expected),
                    "{before:02b} to {after:02b}"
                );
                assert_eq!(transition.started_at, at(10));
                assert_eq!(transition.deadline, at(60));
                assert!(transition.affected.check_entries().is_ok());
                round_trip(transition);
            }
        }
    }
}

#[test]
fn removing_audit_streaming_then_collection_keeps_independent_deadlines() {
    let both = enabling(&AUDIT_CAPABILITIES);
    let collection_only = enabling(&[AUDIT_LOG]);
    let neither = enabling(&[]);

    let first = assess(
        &both,
        &collection_only,
        &[],
        &counts(0, 0),
        context(1, 2, 10),
    );
    let [streaming_grace] = first.as_slice() else {
        panic!("one transition keeps audit.log.streaming: {first:?}");
    };
    assert_eq!(streaming_grace.affected, removed(&[AUDIT_LOG_STREAMING]));
    assert_eq!(streaming_grace.started_at, at(10));
    assert_eq!(streaming_grace.deadline, at(60));

    let second = assess(
        &collection_only,
        &neither,
        std::slice::from_ref(streaming_grace),
        &counts(0, 0),
        context(2, 3, 30),
    );
    let [collection_grace] = second.as_slice() else {
        panic!("one transition keeps audit.log: {second:?}");
    };
    assert_eq!(
        collection_grace.affected,
        removed(&[AUDIT_LOG]),
        "audit.log.streaming is already disabled under its grace and is not removed again"
    );
    assert_eq!(collection_grace.started_at, at(30));
    assert_eq!(collection_grace.deadline, at(80));
    assert_ne!(
        collection_grace.transition_id,
        streaming_grace.transition_id
    );
    assert_eq!(
        streaming_grace.deadline,
        at(60),
        "removing audit.log later leaves audit.log.streaming's deadline unchanged"
    );
}
