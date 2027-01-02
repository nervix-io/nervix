//! Licensing statement values, incarnation-bound connectivity observations, the licensing stop
//! reason, and pure synchronous capability and audit-log verdict boundary decisions.
//!
//! Layer: vocabulary.
//! - **Owns.** Licensing statement bodies, credential redaction, local connectivity/tenure
//!   bindings, why licensing stops processing, `CapabilityVerdict`, `AuditLogUse`, and pure
//!   synchronous capability-grace and audit-log verdict boundary decisions.
//! - **Depends on.** Licensing vocabulary, node identities, timestamps and serialization.
//! - **Must not know.** Parser state, transport requests, consensus state or runtime enforcement.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;
use thiserror::Error;

use crate::{ClusterNodeIdentity, Timestamp};

/// Why the licensing stop gate stops processing (specification §10.7). The only cause is the firm
/// end of an ephemeral activation's lifetime: a persistent activation never stops processing.
///
/// Its declared name, `as_ref()`, is the one `DESCRIBE LICENSE` reports as the processing stop
/// reason and the one its serialized `reason` tag carries.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Error,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[serde(tag = "reason", rename_all = "snake_case", deny_unknown_fields)]
#[strum(serialize_all = "snake_case")]
pub enum LicensingStopReason {
    #[error("ephemeral activation expired at {expired_at}")]
    EphemeralExpired { expired_at: Timestamp },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LicensingConnectivity {
    pub last_success: Option<Timestamp>,
    pub last_failure: Option<Timestamp>,
    pub state: LicensingConnectionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LicensingConnectivityPublication {
    pub leader: ClusterNodeIdentity,
    pub term: u64,
    pub observation: LicensingConnectivity,
}

/// Only the current observation travels through membership-scoped gossip; it grants no rights.
///
/// Its declared name, `as_ref()`, is the connectivity state `DESCRIBE LICENSE` reports and the one
/// its serialized `state` tag carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, AsRefStr)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
#[strum(serialize_all = "snake_case")]
pub enum LicensingConnectionState {
    #[default]
    Unknown,
    Reachable,
    Unreachable {
        since: Timestamp,
        last_failure: LicensingTransportFailure,
    },
    Refusing {
        since: Timestamp,
        last_refusal: nervix_licensing_vocabulary::ProblemCode,
    },
}

/// How a request to the licensing service failed without an answer. Its declared name, `as_ref()`,
/// is the connectivity failure `DESCRIBE LICENSE` reports and its serialized spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, AsRefStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum LicensingTransportFailure {
    Transport,
    Timeout,
}

/// An activation credential is transient input; durable execution retains only verified output.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct ActivateLicense {
    pub kind: nervix_licensing_vocabulary::ActivationKind,
    pub license_key: String,
}

impl std::fmt::Debug for ActivateLicense {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActivateLicense")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RefreshLicense;

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ReleaseLicense;

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RotateLicenseClusterKey;

impl Drop for ActivateLicense {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.license_key);
    }
}

/// A capability's state for its owner. A capability whose removal affects existing use, such as
/// `storage.encryption`, one of its external key providers, `audit.log` or `audit.log.streaming`,
/// stays permitted until its removal grace ends; `licensing.dummy`, whose removal affects nothing,
/// is only ever enabled or disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityVerdict<T = Timestamp> {
    Enabled,
    Disabled,
    PermittedUntil { deadline: T },
}

impl<T: Copy> CapabilityVerdict<T> {
    /// Resolves one capability's verdict from whether the committed conditions currently enable
    /// it and the latest active removal-grace deadline (if any). Re-enabling a capability ends its
    /// removal grace immediately.
    pub const fn from_state(enabled: bool, active_grace_until: Option<T>) -> Self {
        if enabled {
            Self::Enabled
        } else if let Some(deadline) = active_grace_until {
            Self::PermittedUntil { deadline }
        } else {
            Self::Disabled
        }
    }

    /// The state `DESCRIBE LICENSE` reports; a permitted capability also reports its deadline.
    pub const fn state_name(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
            Self::PermittedUntil { .. } => "permitted",
        }
    }

    pub const fn permitted_until(self) -> Option<T> {
        match self {
            Self::PermittedUntil { deadline } => Some(deadline),
            Self::Enabled | Self::Disabled => None,
        }
    }
}

impl<T: Ord + Copy> CapabilityVerdict<T> {
    /// The verdict of a use that needs both this capability and `other`: disabled when either is,
    /// permitted until the earlier deadline when either is permitted only under a removal grace,
    /// and enabled when both are.
    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Disabled, _) | (_, Self::Disabled) => Self::Disabled,
            (
                Self::PermittedUntil { deadline: first },
                Self::PermittedUntil { deadline: second },
            ) => Self::PermittedUntil {
                deadline: first.min(second),
            },
            (Self::PermittedUntil { deadline }, Self::Enabled)
            | (Self::Enabled, Self::PermittedUntil { deadline }) => {
                Self::PermittedUntil { deadline }
            }
            (Self::Enabled, Self::Enabled) => Self::Enabled,
        }
    }
}

/// Evaluates whether one committed capability removal transition keeps its capability permitted at
/// committed licensing time `now`, returning its effective grace deadline when active.
///
/// A closed stop gate ends every grace at once. An ephemeral activation's expiry bounds the
/// transition's effective deadline. A zero-grace transition (`started_at == deadline`), a
/// transition that has not started (`started_at > now`), or one whose effective deadline has been
/// reached (`effective_until <= now`) keeps nothing permitted.
///
/// Generic over any totally ordered instant coordinate (`Timestamp` in production, whose `Ord` is
/// isomorphic to its signed 64-bit Unix nanosecond `i64` coordinate).
pub fn effective_capability_grace<T: Ord + Copy>(
    started_at: T,
    deadline: T,
    ephemeral_expires_at: Option<T>,
    now: T,
    stopped: bool,
) -> Option<T> {
    if stopped {
        return None;
    }
    let until = match ephemeral_expires_at {
        Some(expiry) => deadline.min(expiry),
        None => deadline,
    };
    (started_at <= now && until > now).then_some(until)
}

/// One use of audit logging, by which cluster permissions it requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditLogUse {
    /// Collecting audit events and directly reading retained audit history. Needs `audit.log`
    /// alone.
    Collection,
    /// Sending copies of audit events to an external destination. Needs both `audit.log` and
    /// `audit.log.streaming` at once.
    Streaming,
}

impl AuditLogUse {
    /// The effective verdict for this audit logging use given the `audit.log` and
    /// `audit.log.streaming` verdicts from one committed policy cut.
    pub fn verdict<T: Ord + Copy>(
        self,
        audit_log: CapabilityVerdict<T>,
        audit_log_streaming: CapabilityVerdict<T>,
    ) -> CapabilityVerdict<T> {
        match self {
            Self::Collection => audit_log,
            Self::Streaming => audit_log.and(audit_log_streaming),
        }
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    /// The string a serialized enum value carries under `tag`, or the value itself when untagged.
    fn serialized_name(value: impl Serialize, tag: Option<&str>) -> String {
        let serialized = serde_json::to_value(value).assured("licensing values serialize");
        let name = match tag {
            Some(tag) => &serialized[tag],
            None => &serialized,
        };
        match name.as_str() {
            Some(name) => name.to_owned(),
            None => panic!("the serialized name is a string, found {name}"),
        }
    }

    /// `DESCRIBE LICENSE` reports each state under its declared name, the spelling its serialized
    /// form carries, so a program reading either reads one name.
    #[test]
    fn every_reported_licensing_name_is_its_serialized_spelling() {
        let at = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let stop = LicensingStopReason::EphemeralExpired { expired_at: at };
        assert_eq!(stop.as_ref(), "ephemeral_expired");
        assert_eq!(serialized_name(stop, Some("reason")), stop.as_ref());
        let states = [
            LicensingConnectionState::Unknown,
            LicensingConnectionState::Reachable,
            LicensingConnectionState::Unreachable {
                since: at,
                last_failure: LicensingTransportFailure::Timeout,
            },
            LicensingConnectionState::Refusing {
                since: at,
                last_refusal: nervix_licensing_vocabulary::ProblemCode::LicenseKeyRevoked,
            },
        ];
        let mut names = Vec::with_capacity(states.len());
        for state in states {
            assert_eq!(serialized_name(state, Some("state")), state.as_ref());
            names.push(state.as_ref().to_owned());
        }
        assert_eq!(names, ["unknown", "reachable", "unreachable", "refusing"]);
        for (failure, name) in [
            (LicensingTransportFailure::Transport, "transport"),
            (LicensingTransportFailure::Timeout, "timeout"),
        ] {
            assert_eq!(failure.as_ref(), name);
            assert_eq!(serialized_name(failure, None), name);
        }
    }

    #[test]
    fn effective_capability_grace_enforces_exact_deadlines_zero_grace_ephemeral_and_stop() {
        let t0 = Timestamp::from_unix_nanos(1_700_000_000_000_000_000);
        let t1 = Timestamp::from_unix_nanos(1_700_000_060_000_000_000);
        let t2 = Timestamp::from_unix_nanos(1_700_000_120_000_000_000);
        let just_before_t1 = Timestamp::from_unix_nanos(1_700_000_059_999_999_999);

        assert_eq!(
            effective_capability_grace(t0, t1, None, just_before_t1, false),
            Some(t1)
        );
        assert_eq!(
            effective_capability_grace(t0, t1, None, t1, false),
            None,
            "the grace ends at the exact instant of its deadline"
        );
        assert_eq!(
            effective_capability_grace(t0, t0, None, t0, false),
            None,
            "zero grace keeps nothing permitted"
        );
        assert_eq!(
            effective_capability_grace(t0, t2, Some(t1), just_before_t1, false),
            Some(t1),
            "ephemeral expiry bounds the effective deadline"
        );
        assert_eq!(
            effective_capability_grace(t0, t2, Some(t1), t1, false),
            None,
            "reaching ephemeral expiry ends the grace at once"
        );
        assert_eq!(
            effective_capability_grace(t0, t2, None, t0, true),
            None,
            "a closed stop gate ends every grace"
        );
    }

    #[test]
    fn audit_log_use_distinguishes_collection_from_streaming_and_uses_earliest_deadline() {
        let earlier = Timestamp::from_unix_nanos(1_700_000_060_000_000_000);
        let later = Timestamp::from_unix_nanos(1_700_000_120_000_000_000);
        assert_eq!(
            AuditLogUse::Collection
                .verdict::<Timestamp>(CapabilityVerdict::Enabled, CapabilityVerdict::Disabled,),
            CapabilityVerdict::Enabled
        );
        assert_eq!(
            AuditLogUse::Streaming
                .verdict::<Timestamp>(CapabilityVerdict::Disabled, CapabilityVerdict::Enabled,),
            CapabilityVerdict::Disabled,
            "a streaming grant alone authorizes no export"
        );
        assert_eq!(
            AuditLogUse::Streaming.verdict(
                CapabilityVerdict::PermittedUntil { deadline: later },
                CapabilityVerdict::PermittedUntil { deadline: earlier },
            ),
            CapabilityVerdict::PermittedUntil { deadline: earlier }
        );
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::{AuditLogUse, CapabilityVerdict, effective_capability_grace};

    fn any_verdict() -> CapabilityVerdict<i64> {
        match kani::any::<u8>() % 3 {
            0 => CapabilityVerdict::Enabled,
            1 => CapabilityVerdict::Disabled,
            _ => CapabilityVerdict::PermittedUntil {
                deadline: kani::any(),
            },
        }
    }

    #[kani::proof]
    fn effective_capability_grace_respects_stop_ephemeral_and_exact_deadline_boundaries() {
        let started_nanos: i64 = kani::any();
        let deadline_nanos: i64 = kani::any();
        let now_nanos: i64 = kani::any();
        let ephemeral_nanos: Option<i64> = kani::any();
        let stopped: bool = kani::any();

        let result = effective_capability_grace(
            started_nanos,
            deadline_nanos,
            ephemeral_nanos,
            now_nanos,
            stopped,
        );

        let expected_until = match ephemeral_nanos {
            Some(expiry) if expiry < deadline_nanos => expiry,
            _ => deadline_nanos,
        };
        let expected = (!stopped && started_nanos <= now_nanos && expected_until > now_nanos)
            .then_some(expected_until);

        assert_eq!(result, expected);

        kani::cover!(
            result.is_some() && ephemeral_nanos.is_none(),
            "persistent transition active before deadline"
        );
        kani::cover!(
            result.is_some() && ephemeral_nanos.is_some_and(|expiry| expiry < deadline_nanos),
            "ephemeral expiry clamps effective deadline"
        );
        kani::cover!(
            !stopped
                && started_nanos <= now_nanos
                && expected_until == now_nanos
                && result.is_none(),
            "exact instant of deadline ends grace"
        );
        kani::cover!(
            !stopped
                && started_nanos == deadline_nanos
                && started_nanos == now_nanos
                && result.is_none(),
            "zero grace keeps nothing permitted"
        );
        kani::cover!(
            stopped && started_nanos <= now_nanos && expected_until > now_nanos && result.is_none(),
            "closed stop gate overrides active grace"
        );
    }

    #[kani::proof]
    fn audit_log_verdict_enforces_streaming_conjunction_and_earliest_deadline() {
        let audit_log = any_verdict();
        let streaming = any_verdict();
        let collection_verdict = AuditLogUse::Collection.verdict(audit_log, streaming);
        let streaming_verdict = AuditLogUse::Streaming.verdict(audit_log, streaming);

        // Collection and direct history reads depend strictly on audit.log alone.
        assert_eq!(collection_verdict, audit_log);

        // Independent reference oracle over full-width nanosecond deadlines for streaming.
        let expected_streaming = match (audit_log, streaming) {
            (CapabilityVerdict::Disabled, _) | (_, CapabilityVerdict::Disabled) => {
                CapabilityVerdict::Disabled
            }
            (CapabilityVerdict::Enabled, CapabilityVerdict::Enabled) => CapabilityVerdict::Enabled,
            (CapabilityVerdict::Enabled, CapabilityVerdict::PermittedUntil { deadline })
            | (CapabilityVerdict::PermittedUntil { deadline }, CapabilityVerdict::Enabled) => {
                CapabilityVerdict::PermittedUntil { deadline }
            }
            (
                CapabilityVerdict::PermittedUntil { deadline: first },
                CapabilityVerdict::PermittedUntil { deadline: second },
            ) => CapabilityVerdict::PermittedUntil {
                deadline: if first <= second { first } else { second },
            },
        };
        assert_eq!(streaming_verdict, expected_streaming);

        kani::cover!(
            audit_log == CapabilityVerdict::Disabled
                && streaming == CapabilityVerdict::Enabled
                && streaming_verdict == CapabilityVerdict::Disabled,
            "streaming grant alone authorizes no export"
        );
        kani::cover!(
            audit_log == CapabilityVerdict::Enabled
                && streaming == CapabilityVerdict::Disabled
                && collection_verdict == CapabilityVerdict::Enabled
                && streaming_verdict == CapabilityVerdict::Disabled,
            "collection remains enabled when streaming is absent"
        );
        kani::cover!(
            matches!(
                (audit_log, streaming, streaming_verdict),
                (
                    CapabilityVerdict::PermittedUntil { deadline: a },
                    CapabilityVerdict::PermittedUntil { deadline: b },
                    CapabilityVerdict::PermittedUntil { deadline: c },
                ) if a < b && c == a
            ),
            "streaming uses earliest deadline when collection grace ends first"
        );
        kani::cover!(
            matches!(
                (audit_log, streaming, streaming_verdict),
                (
                    CapabilityVerdict::PermittedUntil { deadline: a },
                    CapabilityVerdict::PermittedUntil { deadline: b },
                    CapabilityVerdict::PermittedUntil { deadline: c },
                ) if b < a && c == b
            ),
            "streaming uses earliest deadline when streaming grace ends first"
        );
        kani::cover!(
            audit_log == CapabilityVerdict::Enabled
                && streaming == CapabilityVerdict::Enabled
                && streaming_verdict == CapabilityVerdict::Enabled,
            "both enabled permits streaming"
        );
    }
}
