//! Bounded resolution, impact and logical retry identity through production owners.

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    conditions::*,
    impact::*,
    policy_tests::{context, counts, policy, usage},
    representation_properties::{number, text},
    requests::*,
    test_fixture::*,
};

#[test]
fn bolero_conditions_resolution() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            let value = number(input);
            let mut plan = plan();
            plan.operating.quotas.insert(
                PERSISTENT_ACTIVATIONS.to_owned(),
                ConditionValue::Known(Quota::Bounded { value }),
            );
            let mut overrides = empty_conditions();
            overrides.operating.quotas.insert(
                EPHEMERAL_ACTIVATIONS.to_owned(),
                ConditionValue::Known(Quota::Bounded { value }),
            );
            let audit_log = if value & 1 == 1 {
                Capability::Enabled
            } else {
                Capability::Disabled
            };
            let audit_streaming = if (value >> 1) & 1 == 1 {
                Capability::Enabled
            } else {
                Capability::Disabled
            };
            if (value >> 2) & 1 == 1 {
                overrides
                    .usage
                    .capabilities
                    .insert(AUDIT_LOG.to_owned(), ConditionValue::Known(audit_log));
            }
            if (value >> 3) & 1 == 1 {
                overrides.usage.capabilities.insert(
                    AUDIT_LOG_STREAMING.to_owned(),
                    ConditionValue::Known(audit_streaming),
                );
            }
            let resolved = plan
                .resolve(&overrides, resolution_facts(), limits().bytes)
                .assured("complete bounded plan");
            let mut expected = plan.clone();
            expected
                .usage
                .capabilities
                .extend(overrides.usage.capabilities.clone());
            expected.operating.quotas.extend(overrides.operating.quotas);
            assert_eq!(resolved.values(), &expected);
            assert_eq!(
                resolved
                    .values()
                    .usage
                    .capability(AUDIT_LOG)
                    .assured("resolved audit.log capability"),
                if (value >> 2) & 1 == 1 {
                    audit_log
                } else {
                    Capability::Disabled
                }
            );
            assert_eq!(
                resolved
                    .values()
                    .usage
                    .capability(AUDIT_LOG_STREAMING)
                    .assured("resolved audit.log.streaming capability"),
                if (value >> 3) & 1 == 1 {
                    audit_streaming
                } else {
                    Capability::Disabled
                }
            );
            assert_eq!(
                resolved.conditions_digest(),
                &expected
                    .digest(limits().bytes)
                    .assured("complete canonical encoding")
            );
            round_trip(resolved.values());
            let mut suspended_facts = resolution_facts();
            suspended_facts.organization_status = OrganizationStatus::Suspended;
            let suspended = plan
                .resolve(&empty_conditions(), suspended_facts, limits().bytes)
                .assured("organization suspension is an explicit shared input");
            assert_eq!(
                suspended.status(),
                crate::documents::DecisionStatus::Suspended
            );
            assert_eq!(suspended.values().usage, FREE_POLICY.usage());
            assert_eq!(suspended.values().operating, plan.operating);
            // Reversing insertion history cannot change the canonical digest.
            let mut reordered = empty_conditions();
            for (name, value) in expected.usage.capabilities.iter().rev() {
                reordered
                    .usage
                    .capabilities
                    .insert(name.clone(), value.clone());
            }
            for (name, value) in expected.usage.quotas.iter().rev() {
                reordered.usage.quotas.insert(name.clone(), value.clone());
            }
            reordered.operating = expected.operating.clone();
            assert_eq!(
                reordered.digest(limits().bytes).assured("sorted maps"),
                *resolved.conditions_digest()
            );
        });
}

#[test]
fn bolero_impact_assessment() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            // Small counts let the independent expected arithmetic remain explicit and exhaustive
            // at zero and equality, while the checked overflow boundaries have deterministic units.
            let value = number(input) % 1_000;
            let previous = value.checked_add(2).assured("value is below 1000");
            let count = value.checked_add(1).assured("value is below 1000");
            let current = usage(Quota::Bounded { value: previous }, Quota::Unlimited);
            let target = usage(Quota::Bounded { value }, Quota::Unlimited);
            let snapshot = counts(count, 0);
            let trigger = match value % 3 {
                0 => crate::documents::TransitionTrigger::Decision {
                    decision_id: id(100),
                },
                1 => crate::documents::TransitionTrigger::Tick {
                    decision_id: id(100),
                },
                _ => crate::documents::TransitionTrigger::Release {
                    request_id: id(100),
                },
            };
            let mut impact = context(1, if value.is_multiple_of(3) { 2 } else { 1 }, 0);
            impact.trigger = trigger;
            let transitions = assess_impact(
                EffectiveUsage {
                    conditions: &current,
                    transitions: &[],
                },
                ImpactTarget::Usage(&target),
                &snapshot,
                policy(),
                impact.clone(),
                limits().bytes,
            )
            .assured("bounded reduction");
            assert_eq!(transitions.len(), 1);
            assert_eq!(quota_entries(&transitions[0]).len(), 1);
            assert_eq!(
                quota_entries(&transitions[0])[0]
                    .additional_allowance()
                    .assured("new allowance"),
                1
            );
            assert_eq!(transitions[0].deadline, at(100));
            round_trip(&transitions);
            let repeated = assess_impact(
                EffectiveUsage {
                    conditions: &current,
                    transitions: &[],
                },
                ImpactTarget::Usage(&target),
                &snapshot,
                policy(),
                impact.clone(),
                limits().bytes,
            )
            .assured("same replicated inputs");
            assert_eq!(repeated, transitions);
            assert_eq!(
                EffectiveUsage {
                    conditions: &target,
                    transitions: &transitions
                }
                .quota(FIXTURE_QUOTA, at(99))
                .assured("temporary amount"),
                Quota::Bounded { value: count }
            );
            assert_eq!(
                EffectiveUsage {
                    conditions: &target,
                    transitions: &transitions
                }
                .quota(FIXTURE_QUOTA, at(100))
                .assured("deadline removes amount"),
                Quota::Bounded { value }
            );
            // Every combination of the states the conditions in force and the target give every
            // capability whose removal affects existing use (storage.encryption, its four external
            // key providers, audit.log and audit.log.streaming), under the same trigger: exactly
            // the ones the conditions in force enable and the target disables are removed,
            // together in one transition that lists them in catalog order, with the capability
            // grace and no quota entry.
            let affected_capabilities = [
                STORAGE_ENCRYPTION,
                STORAGE_ENCRYPTION_VAULT,
                STORAGE_ENCRYPTION_AWS_KMS,
                STORAGE_ENCRYPTION_GOOGLE_KMS,
                STORAGE_ENCRYPTION_AZURE_KEY_VAULT,
                AUDIT_LOG,
                AUDIT_LOG_STREAMING,
            ];
            let masks = number(input);
            let state = |mask: u64, index: usize| {
                if (mask >> index) & 1 == 1 {
                    Capability::Enabled
                } else {
                    Capability::Disabled
                }
            };
            let before_mask = masks % 128;
            let after_mask = (masks >> 7) % 128;
            let mut previous = current.clone();
            let mut next = current.clone();
            let mut expected = Vec::new();
            for (index, name) in affected_capabilities.into_iter().enumerate() {
                let before = state(before_mask, index);
                let after = state(after_mask, index);
                previous
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Known(before));
                next.capabilities
                    .insert(name.to_owned(), ConditionValue::Known(after));
                if before == Capability::Enabled && after == Capability::Disabled {
                    expected.push(crate::documents::AffectedCapability {
                        condition: name.to_owned(),
                    });
                }
            }
            let removals = assess_impact(
                EffectiveUsage {
                    conditions: &previous,
                    transitions: &[],
                },
                ImpactTarget::Usage(&next),
                &snapshot,
                policy(),
                impact.clone(),
                limits().bytes,
            )
            .assured("bounded removal");
            if expected.is_empty() {
                assert!(
                    removals.is_empty(),
                    "{before_mask:07b} to {after_mask:07b} removes nothing"
                );
            } else {
                assert_eq!(removals.len(), 1);
                assert_eq!(
                    removals[0].affected,
                    crate::documents::AffectedConditions::Capabilities(expected),
                    "{before_mask:07b} to {after_mask:07b}"
                );
                assert_eq!(removals[0].started_at, at(0));
                assert_eq!(removals[0].deadline, at(50));
                assert!(removals[0].affected.check_entries().is_ok());
                round_trip(&removals);
            }
        });
}

#[test]
fn bolero_capability_malformed() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            let value = number(input);
            let bad_text = text(input);
            let name = match value % 3 {
                0 => AUDIT_LOG,
                1 => AUDIT_LOG_STREAMING,
                _ => STORAGE_ENCRYPTION,
            };
            let malformed_extension = match (value >> 2) % 4 {
                0 => serde_json::json!({"state": bad_text}),
                1 => serde_json::json!(value),
                2 => serde_json::json!({"state": "enabled", "extra": bad_text}),
                _ => serde_json::json!([bad_text, null, false]),
            };
            let mut with_extension = plan();
            with_extension.usage.capabilities.insert(
                name.to_owned(),
                ConditionValue::Extension(malformed_extension),
            );
            assert!(
                Catalog::validate(&with_extension, true, false, false).is_err(),
                "service validation refuses extension values for known capability {name}"
            );
            assert!(
                Catalog::validate(&with_extension, true, true, false).is_err(),
                "receiver validation refuses extension values for known capability {name}"
            );
            assert!(
                with_extension.usage.capability(name).is_err(),
                "reading a known capability with an extension value fails"
            );

            let mut misplaced = plan();
            misplaced.usage.quotas.insert(
                name.to_owned(),
                ConditionValue::Known(Quota::Bounded { value }),
            );
            assert!(
                Catalog::validate(&misplaced, true, true, false).is_err(),
                "a capability in the quota map is always refused"
            );

            let duplicated = crate::documents::AffectedConditions::Capabilities(vec![
                crate::documents::AffectedCapability {
                    condition: name.to_owned(),
                },
                crate::documents::AffectedCapability {
                    condition: name.to_owned(),
                },
            ]);
            assert!(
                duplicated.check_entries().is_err(),
                "duplicate capability entries in a transition are always refused"
            );

            if let Ok(raw_json) = serde_json::from_slice::<serde_json::Value>(input) {
                let mut raw = plan();
                raw.usage
                    .capabilities
                    .insert(name.to_owned(), ConditionValue::Extension(raw_json));
                assert!(Catalog::validate(&raw, true, true, false).is_err());
            }
        });
}

#[test]
fn bolero_request_digest() {
    let fixture = Fixture::new();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(256)
        .for_each(|input| {
            for mut request in fixture.requests() {
                request.common_mut().display_name = text(input);
                let digest = request
                    .digest(limits().bytes)
                    .assured("original logical request");
                let mut retry = request.clone();
                retry.common_mut().challenge = Secret::new(text(input));
                retry.common_mut().sent_at = at(100);
                assert_eq!(
                    retry
                        .digest(limits().bytes)
                        .assured("fresh challenge and timestamp"),
                    digest
                );
                let mut original = serde_json::to_value(&request).assured("complete request");
                // Every other top-level field contributes, including the operation and optional
                // committed state. Each mutation remains a valid current request.
                original["display_name"] =
                    serde_json::json!(format!("{}!", request.common().display_name));
                let changed: Request =
                    serde_json::from_value(original).assured("valid changed request");
                assert_ne!(
                    changed.digest(limits().bytes).assured("different name"),
                    digest
                );
                for changed in meaningful_changes(&request, &fixture) {
                    assert_ne!(
                        changed
                            .digest(limits().bytes)
                            .assured("different logical field"),
                        digest
                    );
                }
            }
            let ticket = StreamTicket {
                common: fixture.common(),
                activation_id: id(1),
                state: fixture.committed(),
            };
            let digest = ticket.digest(limits().bytes).assured("ticket identity");
            let mut retry = ticket.clone();
            retry.common.challenge = Secret::new(text(input));
            retry.common.sent_at = at(100);
            assert_eq!(retry.digest(limits().bytes).assured("ticket retry"), digest);
            retry.activation_id = id(99);
            assert_ne!(
                retry.digest(limits().bytes).assured("different activation"),
                digest
            );
        });
}

fn meaningful_changes(request: &Request, fixture: &Fixture) -> Vec<Request> {
    let mut changes = Vec::new();
    for name in [
        "protocol",
        "request_id",
        "aud",
        "cluster_uid",
        "client",
        "key_generation",
        "trust_held",
    ] {
        let mut value = serde_json::to_value(request).assured("complete request");
        value[name] = match name {
            "protocol" => serde_json::json!(2),
            "request_id" | "cluster_uid" => serde_json::json!(id(99)),
            "aud" => serde_json::json!("https://other.example"),
            "client" => serde_json::json!({"product":"nervix-server","version":"changed"}),
            "key_generation" => serde_json::json!(2),
            "trust_held" => {
                serde_json::json!({"working_keys":[],"revocation_serials":[],"succession_serials":[]})
            }
            _ => unreachable!("the local field array is closed"),
        };
        changes.push(serde_json::from_value(value).assured("current changed common field"));
    }
    struct Mutation {
        name: &'static str,
        value: serde_json::Value,
    }
    let mut mutations = vec![];
    if !matches!(request, Request::Create { .. }) {
        mutations.push(Mutation {
            name: "activation_id",
            value: serde_json::json!(id(99)),
        });
    }
    match request {
        Request::Create { .. } => {
            mutations.push(Mutation {
                name: "license_key",
                value: serde_json::json!("different-key"),
            });
            mutations.push(Mutation {
                name: "kind",
                value: serde_json::json!(ActivationKind::Ephemeral),
            });
            mutations.push(Mutation {
                name: "cluster_key",
                value: serde_json::to_value(fixture.working.public_key())
                    .assured("current public key"),
            });
        }
        Request::Refresh { state, .. } => {
            if let RefreshState::Adoption = state {
                let mut committed = request.clone();
                let Request::Refresh { state, .. } = &mut committed else {
                    unreachable!("the matched operation is refresh");
                };
                *state = RefreshState::Committed(fixture.committed());
                changes.push(committed);
            }
            mutations.push(Mutation {
                name: "transitions",
                value: serde_json::json!([fixture_transition(
                    crate::documents::TransitionTrigger::Decision {
                        decision_id: id(100)
                    }
                )]),
            });
        }
        Request::Release { .. } => {
            mutations.push(Mutation {
                name: "reason",
                value: serde_json::json!("different reason"),
            });
            mutations.push(Mutation {
                name: "grants_until",
                value: serde_json::json!(at(1_000)),
            });
        }
        Request::RotateKey { .. } => {
            mutations.push(Mutation {
                name: "new_key",
                value: serde_json::to_value(fixture.cluster.public_key())
                    .assured("current public key"),
            });
            mutations.push(Mutation {
                name: "proof",
                value: serde_json::json!("different-proof"),
            });
        }
    }
    let original = serde_json::to_value(request).assured("complete request");
    if original.get("applied_decision_revision").is_some() {
        mutations.push(Mutation {
            name: "applied_decision_revision",
            value: serde_json::json!(99),
        });
        mutations.push(Mutation {
            name: "applied_conditions_revision",
            value: serde_json::json!(99),
        });
        mutations.push(Mutation {
            name: "licensing_time",
            value: serde_json::json!(at(99)),
        });
    }
    for mutation in mutations {
        let mut value = original.clone();
        value[mutation.name] = mutation.value;
        changes
            .push(serde_json::from_value(value).assured("one meaningful operation field changed"));
    }
    changes
}
