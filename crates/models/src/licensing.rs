//! Licensing statement values, incarnation-bound connectivity observations and the licensing stop
//! reason.
//!
//! Layer: vocabulary.
//! - **Owns.** Licensing statement bodies, credential redaction, local connectivity/tenure bindings
//!   and why licensing stops processing.
//! - **Depends on.** Licensing vocabulary, node identities, timestamps and serialization.
//! - **Must not know.** Parser state, transport requests, policy decisions or runtime enforcement.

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
}
