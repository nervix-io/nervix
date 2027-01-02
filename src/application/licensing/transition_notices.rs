//! Per-node transition warnings from committed licensing facts.
//!
//! Layer: edges.
//! - **Owns.** Typed transition notice parameters and their client/console text rendering.
//! - **Depends on.** Coherent consensus observations, pure policy and the client event bus.
//! - **Must not know.** HTTP, refresh scheduling, signing keys or graph teardown.

use std::collections::BTreeMap;

use nervix_licensing_protocol::documents::AffectedConditions;
use nervix_licensing_vocabulary::Quota;
use nervix_models::Timestamp;
use nervix_primitives::sync::CancellationToken;
use uuid::Uuid;

use crate::{application::session_service::SessionServiceImpl, licensing::policy::evaluate_policy};

#[derive(Debug, Clone, Copy)]
enum LicensingNoticeCode {
    Started,
    Acknowledged,
    Extended,
}

impl LicensingNoticeCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::Started => "transition_started",
            Self::Acknowledged => "transition_acknowledged",
            Self::Extended => "transition_extended",
        }
    }
}

struct LicensingNotice {
    code: LicensingNoticeCode,
    params: LicensingNoticeParameters,
}

struct LicensingNoticeParameters {
    transition_id: Uuid,
    condition: String,
    change: ConditionChange,
    deadline: Timestamp,
}

/// What a transition changed about its condition.
#[derive(Clone, Copy)]
enum ConditionChange {
    /// A quota reduced below the usage it had when the reduction arrived.
    QuotaReduced {
        previous: Quota,
        target: Quota,
        affected_usage: u64,
    },
    /// A capability removed while it was enabled.
    CapabilityRemoved,
}

impl std::fmt::Display for LicensingNotice {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let params = &self.params;
        match params.change {
            ConditionChange::QuotaReduced {
                previous,
                target,
                affected_usage,
            } => write!(
                formatter,
                "Nervix licensing: {}. Transition {} changed {} from {:?} to {:?}; affected usage \
                 {}, deadline {}. Existing usage is protected until the deadline; growth follows \
                 the target quota. Licensing removes nothing. Reduce usage, restore the plan, or \
                 contact the organization administrator.",
                self.code.as_str(),
                params.transition_id,
                params.condition,
                previous,
                target,
                affected_usage,
                params.deadline,
            ),
            ConditionChange::CapabilityRemoved => write!(
                formatter,
                "Nervix licensing: {}. Transition {} removed the capability {}; deadline {}. Its \
                 existing uses stay permitted until the deadline, and the capability is disabled \
                 from then on. Licensing removes nothing. Restore the plan, or contact the \
                 organization administrator.",
                self.code.as_str(),
                params.transition_id,
                params.condition,
                params.deadline,
            ),
        }
    }
}

/// One condition a transition affects, with what it changed.
struct AffectedCondition {
    condition: String,
    change: ConditionChange,
}

/// The conditions one transition affects, each with what it changed.
fn condition_changes(affected: AffectedConditions) -> Vec<AffectedCondition> {
    match affected {
        AffectedConditions::Quotas(quotas) => quotas
            .into_iter()
            .map(|affected| AffectedCondition {
                change: ConditionChange::QuotaReduced {
                    previous: affected.previous,
                    target: affected.target,
                    affected_usage: affected.usage,
                },
                condition: affected.condition,
            })
            .collect(),
        AffectedConditions::Capabilities(capabilities) => capabilities
            .into_iter()
            .map(|affected| AffectedCondition {
                condition: affected.condition,
                change: ConditionChange::CapabilityRemoved,
            })
            .collect(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Observation {
    until: Timestamp,
    acknowledged: bool,
    state: TransitionNoticeState,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TransitionNoticeState {
    Active,
    Ended,
}

pub(in crate::application) async fn run(service: SessionServiceImpl, shutdown: CancellationToken) {
    let observer = service.inner.consensus.observer();
    let mut applied = observer.subscribe_applied();
    let mut announced = BTreeMap::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        let policy = evaluate_policy(observer.licensing_snapshot());
        let mut current = BTreeMap::new();
        if let Some(initialized) = &policy.snapshot.initialized {
            for (transition, until, acknowledged) in policy.transitions() {
                for AffectedCondition { condition, change } in
                    condition_changes(transition.affected)
                {
                    let state = if initialized.record.licensing_time < until {
                        TransitionNoticeState::Active
                    } else {
                        TransitionNoticeState::Ended
                    };
                    let observation = Observation {
                        until,
                        acknowledged,
                        state,
                    };
                    let key = (transition.transition_id, condition.clone());
                    let code = notice_code(announced.get(&key), observation);
                    current.insert(key, observation);
                    if let Some(code) = code {
                        let notice = LicensingNotice {
                            code,
                            params: LicensingNoticeParameters {
                                transition_id: transition.transition_id,
                                condition,
                                change,
                                deadline: until,
                            },
                        };
                        tracing::warn!(code = notice.code.as_str(), transition_id = %notice.params.transition_id, "licensing transition warning");
                        service.inner.events.relay_warning(
                            nervix_client_wire::NoticeKind::Licensing,
                            notice.to_string(),
                        );
                    }
                }
            }
        }
        announced = current;
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            result = applied.changed() => { if result.is_err() { break; } },
        }
    }
}

fn notice_code(
    previous: Option<&Observation>,
    current: Observation,
) -> Option<LicensingNoticeCode> {
    if previous == Some(&current) {
        return None;
    }
    if current.state == TransitionNoticeState::Ended {
        return None;
    }
    match previous {
        Some(previous) if current.acknowledged && !previous.acknowledged => {
            Some(LicensingNoticeCode::Acknowledged)
        }
        Some(previous) if current.until > previous.until => Some(LicensingNoticeCode::Extended),
        None => Some(LicensingNoticeCode::Started),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use nervix_licensing_protocol::documents::{AffectedCapability, AffectedQuota};

    use super::*;

    /// The text of the notice that starts the transition keeping `condition` after `change`.
    fn started(condition: &str, change: ConditionChange) -> String {
        LicensingNotice {
            code: LicensingNoticeCode::Started,
            params: LicensingNoticeParameters {
                transition_id: Uuid::from_u128(7),
                condition: condition.to_owned(),
                change,
                deadline: Timestamp::from_unix_nanos(1_700_000_000_000_000_000),
            },
        }
        .to_string()
    }

    #[test]
    fn a_removed_capability_notice_names_the_capability_and_when_its_grace_ends() {
        let changes =
            condition_changes(AffectedConditions::Capabilities(vec![AffectedCapability {
                condition: "storage.encryption".to_owned(),
            }]));
        let [affected] = changes.as_slice() else {
            panic!("a transition that removes one capability affects one condition");
        };
        assert_eq!(affected.condition, "storage.encryption");
        let text = started(&affected.condition, affected.change);
        let deadline = Timestamp::from_unix_nanos(1_700_000_000_000_000_000).to_string();
        assert!(
            text.starts_with("Nervix licensing: transition_started. "),
            "{text}"
        );
        assert!(
            text.contains(&format!(
                "removed the capability storage.encryption; deadline {deadline}."
            )),
            "{text}"
        );
        assert!(
            text.contains("disabled from then on"),
            "the notice says what happens at the deadline: {text}"
        );
        assert!(
            !text.contains("usage"),
            "a removed capability has no usage to report: {text}"
        );
    }

    #[test]
    fn a_transition_that_removes_several_providers_gives_one_notice_naming_each() {
        let providers = [
            "storage.encryption.google_kms",
            "storage.encryption.azure_key_vault",
        ];
        let changes = condition_changes(AffectedConditions::Capabilities(
            providers
                .iter()
                .map(|name| AffectedCapability {
                    condition: (*name).to_owned(),
                })
                .collect(),
        ));
        assert_eq!(
            changes.len(),
            providers.len(),
            "one condition change per removed provider"
        );
        for (affected, provider) in changes.iter().zip(providers) {
            assert_eq!(affected.condition, provider);
            let text = started(&affected.condition, affected.change);
            assert!(
                text.contains(&format!("removed the capability {provider}; deadline ")),
                "{text}"
            );
            for other in providers {
                if other == provider {
                    continue;
                }
                assert!(
                    !text.contains(other),
                    "the notice for {provider} names no other provider: {text}"
                );
            }
        }
    }

    #[test]
    fn a_reduced_quota_notice_keeps_its_bounds_and_the_affected_usage() {
        let changes = condition_changes(AffectedConditions::Quotas(vec![AffectedQuota {
            condition: "fixture.quota".to_owned(),
            previous: Quota::Unlimited,
            target: Quota::Bounded { value: 4 },
            usage: 7,
        }]));
        let [affected] = changes.as_slice() else {
            panic!("a transition that reduces one quota affects one condition");
        };
        assert_eq!(affected.condition, "fixture.quota");
        let text = started(&affected.condition, affected.change);
        assert!(
            text.contains(
                "changed fixture.quota from Unlimited to Bounded { value: 4 }; affected usage 7"
            ),
            "{text}"
        );
    }

    #[test]
    fn removing_audit_log_and_streaming_together_gives_one_notice_for_each() {
        let audit_caps = ["audit.log", "audit.log.streaming"];
        let changes = condition_changes(AffectedConditions::Capabilities(
            audit_caps
                .iter()
                .map(|name| AffectedCapability {
                    condition: (*name).to_owned(),
                })
                .collect(),
        ));
        assert_eq!(changes.len(), 2);
        for (affected, capability) in changes.iter().zip(audit_caps) {
            assert_eq!(affected.condition, capability);
            let text = started(&affected.condition, affected.change);
            assert!(
                text.contains(&format!("removed the capability {capability}; deadline ")),
                "{text}"
            );
        }
    }
}
