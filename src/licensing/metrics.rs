//! Prometheus projection of the node's single licensing publication.
//!
//! Layer: edges.
//! - **Owns.** Licensing gauge/request families and their fixed label sets.
//! - **Depends on.** The published policy, leadership observation and the shared metrics registry.
//! - **Must not know.** Policy evaluation, admission decisions or service orchestration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns licensing metric exposition")
)]

use meticulous::ResultExt as _;
use nervix_approx_into::ApproxInto as _;
use nervix_consensus::Observer;
use nervix_licensing_protocol::requests::Operation;
use prometheus::{
    core::{Collector, Desc},
    proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType},
};

use super::{LicensingPolicy, PolicyHandle};
use crate::metrics::RuntimeMetrics;

const STATES: [&str; 8] = [
    "free",
    "licensed_fresh",
    "licensed_due",
    "licensed_overdue",
    "lapsed",
    "stopped",
    "releasing",
    "degraded",
];
const FAMILIES: [(&str, &str, &[&str]); 7] = [
    (
        "nervix_licensing_state",
        "Current published licensing state.",
        &["state"],
    ),
    (
        "nervix_licensing_decision_revision",
        "Committed licensing decision revision, absent in free mode.",
        &[],
    ),
    (
        "nervix_licensing_deadline_timestamp_seconds",
        "Existing committed licensing deadlines as Unix seconds.",
        &["deadline"],
    ),
    (
        "nervix_licensing_licensing_time_seconds",
        "Committed licensing time as Unix seconds.",
        &[],
    ),
    (
        "nervix_licensing_requests_total",
        "Licensing requests by operation and outcome on the leader.",
        &["operation", "outcome"],
    ),
    (
        "nervix_licensing_stream_connected",
        "Whether the leader holds a licensing event stream.",
        &[],
    ),
    (
        "nervix_licensing_transitions_active",
        "Committed licensing transitions with a future deadline.",
        &[],
    ),
];

struct LicensingCollector {
    policy: PolicyHandle,
    observer: Observer,
    descs: Vec<Desc>,
}

pub(crate) fn register(metrics: &RuntimeMetrics, policy: PolicyHandle, observer: Observer) {
    let descs = FAMILIES
        .iter()
        .map(|(name, help, labels)| {
            Desc::new(
                (*name).to_string(),
                (*help).to_string(),
                labels.iter().map(|label| (*label).to_string()).collect(),
                // Prometheus fixes this argument's map type; the descriptor has no constant labels.
                Default::default(),
            )
            .assured("licensing family and label declarations satisfy Prometheus rules")
        })
        .collect();
    metrics
        .register_collector(Box::new(LicensingCollector {
            policy,
            observer,
            descs,
        }))
        .assured("licensing families register once per node");
}

impl Collector for LicensingCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }
    fn collect(&self) -> Vec<MetricFamily> {
        let current = self.policy.current();
        let leader =
            self.observer.current_leader_now().as_ref() == Some(self.observer.local_node_id());
        families(&current, leader, Some(&self.policy))
    }
}

fn family(index: usize, kind: MetricType) -> MetricFamily {
    let (name, help, _) = FAMILIES[index];
    let mut family = MetricFamily::default();
    family.set_name(name.to_string());
    family.set_help(help.to_string());
    family.set_field_type(kind);
    family
}

fn sample(family: &mut MetricFamily, labels: &[(&str, &str)], value: f64) {
    let mut metric = Metric::default();
    let mut pairs = Vec::with_capacity(labels.len());
    for (name, value) in labels {
        let mut label = LabelPair::default();
        label.set_name((*name).to_string());
        label.set_value((*value).to_string());
        pairs.push(label);
    }
    metric.set_label(pairs);
    if family.get_field_type() == MetricType::COUNTER {
        let mut counter = Counter::default();
        counter.set_value(value);
        metric.set_counter(counter);
    } else {
        let mut gauge = Gauge::default();
        gauge.set_value(value);
        metric.set_gauge(gauge);
    }
    family.mut_metric().push(metric);
}

fn families(
    policy: &LicensingPolicy,
    leader: bool,
    observations: Option<&PolicyHandle>,
) -> Vec<MetricFamily> {
    let mut output = Vec::with_capacity(FAMILIES.len());
    let mut state = family(0, MetricType::GAUGE);
    for name in STATES {
        sample(
            &mut state,
            &[("state", name)],
            if name == policy.state_name() {
                1.0
            } else {
                0.0
            },
        );
    }
    output.push(state);
    let mut revision = family(1, MetricType::GAUGE);
    let mut deadlines = family(2, MetricType::GAUGE);
    if let Some(initialized) = &policy.snapshot.initialized {
        if let nervix_consensus::LicensingMode::Activated(activation) = &initialized.record.mode {
            sample(
                &mut revision,
                &[],
                activation.decision.revision.approx_into(),
            );
        }
        if let Some(Ok(verified)) = &initialized.verification {
            let timing = &verified.decision.timing;
            for (name, at) in [
                ("refresh_after", Some(timing.refresh_after)),
                ("overdue_at", Some(timing.overdue_at)),
                ("valid_until", timing.valid_until),
                ("term_ends_at", Some(timing.term_ends_at)),
            ] {
                if let Some(at) = at {
                    let seconds: f64 = at.timestamp().approx_into();
                    sample(&mut deadlines, &[("deadline", name)], seconds);
                }
            }
        }
        if let nervix_consensus::LicensingMode::Activated(activation) = &initialized.record.mode
            && let Some(expiry) = activation.binding.ephemeral_expires_at
        {
            let nanos: f64 = expiry.unix_nanos().approx_into();
            sample(
                &mut deadlines,
                &[("deadline", "ephemeral_expires_at")],
                nanos / 1_000_000_000.0,
            );
        }
        if let nervix_consensus::LicensingMode::Released(release) = &initialized.record.mode {
            sample(
                &mut revision,
                &[],
                release.activation.decision.revision.approx_into(),
            );
        }
    }
    if let Some(initialized) = &policy.snapshot.initialized
        && let Some(next) = policy
            .transitions()
            .iter()
            .map(|(_, until, _)| *until)
            .filter(|at| *at > initialized.record.licensing_time)
            .min()
    {
        let seconds: f64 = next.into_datetime().timestamp().approx_into();
        sample(&mut deadlines, &[("deadline", "next_grant")], seconds);
    }
    output.push(revision);
    output.push(deadlines);
    let mut time = family(3, MetricType::GAUGE);
    if let Some(initialized) = &policy.snapshot.initialized {
        let nanos: f64 = initialized.record.licensing_time.unix_nanos().approx_into();
        sample(&mut time, &[], nanos / 1_000_000_000.0);
    }
    output.push(time);
    if leader {
        let mut requests = family(4, MetricType::COUNTER);
        for operation in Operation::ALL {
            for outcome in super::RequestOutcome::ALL {
                sample(
                    &mut requests,
                    &[
                        ("operation", operation.as_str()),
                        ("outcome", outcome.as_str()),
                    ],
                    match observations {
                        Some(handle) => handle.request_count(*operation, outcome).approx_into(),
                        None => 0.0,
                    },
                );
            }
        }
        output.push(requests);
        let mut connected = family(5, MetricType::GAUGE);
        let value = match observations {
            Some(handle) if handle.stream_connected() => 1.0,
            _ => 0.0,
        };
        sample(&mut connected, &[], value);
        output.push(connected);
    }
    let mut transitions = family(6, MetricType::GAUGE);
    let active_transitions = policy.active_transition_count();
    sample(&mut transitions, &[], active_transitions.approx_into());
    output.push(transitions);
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_follower_omits_connectivity_and_uninitialized_values() {
        let policy =
            crate::licensing::policy::evaluate_policy(nervix_consensus::LicensingSnapshot {
                initialized: None,
                revision: None,
            });
        let follower = families(&policy, false, None);
        for name in [
            "nervix_licensing_requests_total",
            "nervix_licensing_stream_connected",
        ] {
            assert!(!follower.iter().any(|family| family.name() == name));
            assert!(
                families(&policy, true, None)
                    .iter()
                    .any(|family| family.name() == name && !family.get_metric().is_empty())
            );
        }
        for name in [
            "nervix_licensing_decision_revision",
            "nervix_licensing_deadline_timestamp_seconds",
            "nervix_licensing_licensing_time_seconds",
        ] {
            assert!(
                follower
                    .iter()
                    .any(|family| family.name() == name && family.get_metric().is_empty())
            );
        }
    }

    #[test]
    fn active_audit_capability_graces_surface_in_transition_count_and_next_grant_metric() {
        use std::time::Duration;

        use meticulous::OptionExt as _;
        use nervix_consensus::{
            ActivationBinding, ActivationState, ClusterIdentity, ClusterLicensingState,
            CommittedLicenseTransitions, LicensingEnvironment, LicensingMode, LicensingRecord,
            LicensingSnapshot, ReceivedLicenseDecision, ReleaseConfirmation, ReleaseState,
            StoredDecision, StoredDecisionOperation, StoredLicenseTransitions,
            VerifiedLicenseDecision,
        };
        use nervix_licensing_protocol::{
            conditions::{AUDIT_LOG, AUDIT_LOG_STREAMING},
            documents::{
                AffectedCapability, AffectedConditions, DecisionResponse, Transition,
                TransitionTrigger,
            },
            test_fixture::{self, Fixture},
        };
        use nervix_models::{CommandExecutionReference, Timestamp};
        use nervix_primitives::sync::Arc;

        let fixture = Fixture::new();
        let decision = fixture.decision();
        let now = Timestamp::try_from(decision.issued_at).assured("fixture time fits");
        let received = ReceivedLicenseDecision::from_response(
            DecisionResponse {
                decision: fixture.sign(&decision),
                trust: fixture.documents(),
                server_time: decision.issued_at,
            },
            now,
            decision.in_reply_to,
            &[],
            &LicensingEnvironment::testing(
                decision.service.clone(),
                fixture.embedded(),
                test_fixture::limits().bytes,
            ),
        )
        .assured("fixture decision verifies");

        let base = test_fixture::capability_transition(TransitionTrigger::Release {
            request_id: test_fixture::id(9),
        });
        let streaming_deadline = test_fixture::at(60);
        let collection_deadline = test_fixture::at(120);
        let streaming_transition = Transition {
            transition_id: test_fixture::id(91),
            deadline: streaming_deadline,
            affected: AffectedConditions::Capabilities(vec![AffectedCapability {
                condition: AUDIT_LOG_STREAMING.to_owned(),
            }]),
            ..base.clone()
        };
        let collection_transition = Transition {
            transition_id: test_fixture::id(92),
            deadline: collection_deadline,
            affected: AffectedConditions::Capabilities(vec![AffectedCapability {
                condition: AUDIT_LOG.to_owned(),
            }]),
            ..base
        };
        let transitions = StoredLicenseTransitions::new(
            &[streaming_transition, collection_transition],
            test_fixture::limits(),
        )
        .assured("fixture transitions fit document bounds");
        let identity = ClusterIdentity {
            cluster_uid: decision.activation.cluster_uid,
            created_at: Timestamp::try_from(decision.activation.created_at)
                .assured("created_at fits"),
            key_generation: std::num::NonZeroU64::new(decision.activation.generation)
                .assured("generation is nonzero"),
            ever_activated: true,
            kid: fixture.cluster.key_id().clone(),
            public_jwk: fixture.cluster.public_key().clone(),
        };
        let activation = ActivationState {
            binding: ActivationBinding::from_verified(&decision, "TESTABCD".to_owned())
                .assured("binding is valid"),
            decision: StoredDecision {
                bytes: received.bytes.clone(),
                revision: decision.decision_revision,
                conditions_revision: decision.conditions.conditions_revision,
                transition_conditions_revisions: Vec::new(),
                operation: StoredDecisionOperation::Apply,
                issued_at: now,
                received_at: now,
                request_id: decision.in_reply_to,
            },
            transitions: CommittedLicenseTransitions::default(),
        };
        let grants_until =
            Timestamp::try_from(collection_deadline).assured("collection deadline fits");

        let build_policy = |at: Timestamp| {
            let state = ClusterLicensingState {
                identity: identity.clone(),
                record: Arc::new(LicensingRecord {
                    licensing_time: at,
                    trust: received.trust.clone(),
                    mode: LicensingMode::Released(Box::new(ReleaseState {
                        reference: CommandExecutionReference::parse(
                            test_fixture::id(9).to_string(),
                        )
                        .assured("UUID is a valid execution reference"),
                        activation: activation.clone(),
                        identity: identity.clone(),
                        request_id: test_fixture::id(9),
                        released_at: now,
                        grants_until: Some(grants_until),
                        transitions: transitions.clone(),
                        confirmation: ReleaseConfirmation::Confirmed,
                    })),
                }),
                verification: Some(Ok(VerifiedLicenseDecision {
                    decision: Arc::new(decision.clone()),
                    signing_key_revoked: false,
                    conditions_not_understood: 0,
                })),
                rotation: None,
            };
            crate::licensing::policy::evaluate_policy(LicensingSnapshot {
                initialized: Some(state),
                revision: Some(1),
            })
        };

        let next_grant_of = |collected: &[MetricFamily]| -> Option<f64> {
            collected
                .iter()
                .find(|f| f.name() == "nervix_licensing_deadline_timestamp_seconds")
                .and_then(|f| {
                    f.get_metric().iter().find(|m| {
                        m.get_label()
                            .iter()
                            .any(|l| l.name() == "deadline" && l.value() == "next_grant")
                    })
                })
                .map(|m| m.get_gauge().value())
        };
        let transitions_active_of = |collected: &[MetricFamily]| -> f64 {
            collected
                .iter()
                .find(|f| f.name() == "nervix_licensing_transitions_active")
                .assured("transitions_active family exists")
                .get_metric()[0]
                .get_gauge()
                .value()
        };

        // Both active: transitions_active = 2, next_grant = earlier (streaming) deadline.
        let both_active = families(&build_policy(now), false, None);
        assert_eq!(transitions_active_of(&both_active), 2.0);
        let expected_streaming_secs: f64 = streaming_deadline.timestamp().approx_into();
        assert_eq!(next_grant_of(&both_active), Some(expected_streaming_secs));

        // Exact instant streaming ends: transitions_active = 1, next_grant advances to collection.
        let at_streaming_end =
            Timestamp::try_from(streaming_deadline).assured("streaming deadline fits");
        let after_streaming = families(&build_policy(at_streaming_end), false, None);
        assert_eq!(transitions_active_of(&after_streaming), 1.0);
        let expected_collection_secs: f64 = collection_deadline.timestamp().approx_into();
        assert_eq!(
            next_grant_of(&after_streaming),
            Some(expected_collection_secs)
        );

        // One nanosecond before collection ends: still 1 active.
        let at_collection_end =
            Timestamp::try_from(collection_deadline).assured("collection deadline fits");
        let just_before_end = at_collection_end
            .checked_sub(Duration::from_nanos(1))
            .assured("1ns before deadline fits");
        let before_end = families(&build_policy(just_before_end), false, None);
        assert_eq!(transitions_active_of(&before_end), 1.0);
        assert_eq!(next_grant_of(&before_end), Some(expected_collection_secs));

        // Exact instant collection ends: transitions_active = 0 and next_grant disappears.
        let after_both = families(&build_policy(at_collection_end), false, None);
        assert_eq!(transitions_active_of(&after_both), 0.0);
        assert_eq!(next_grant_of(&after_both), None);
    }
}
