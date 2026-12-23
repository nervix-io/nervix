//! Operations an operator requested that wait, and what can end their wait by hand.
//!
//! Layer: vocabulary.
//! - **Owns.** The identity, kind, domain, age and clause of a waiting operation, as a domain record
//!   or the server that runs it shows it, whether it can be forced through, and the statements that
//!   call one off, force one through and list them.
//! - **Depends on.** Execution references, domain records, the wait limit clause and serialization.
//! - **Must not know.** How an operation drains, how consensus resolves one, or how clients show it.

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::IntoStaticStr;

use crate::{
    CommandExecutionReference, DomainName, DomainState, LicensingStopReason, Timestamp, WaitLimit,
};

/// What a waiting operation does once it stops waiting.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum WaitingOperationKind {
    /// A domain `STOP`.
    Stop,
    /// A `SYNC` of a domain. No record shows it: only the server that runs it knows of it.
    Sync,
}

impl WaitingOperationKind {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    /// The statement the operation was requested with.
    pub fn statement(self) -> &'static str {
        match self {
            Self::Stop => "STOP",
            Self::Sync => "SYNC",
        }
    }

    /// Whether `ENFORCE '<id>'` forces such an operation through. A `STOP` is, by cutting the work in
    /// its way. A `SYNC` waits for copies to be made, and none can be forced into being.
    pub fn can_be_enforced(self) -> bool {
        match self {
            Self::Stop => true,
            Self::Sync => false,
        }
    }
}

/// One request for an operation that still waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingOperation {
    /// The execution reference the request was made under, which `CANCEL` and `ENFORCE` name. A
    /// request Nervix made itself, such as the licensing stop gate's, has none: nothing calls it
    /// off.
    pub id: Option<CommandExecutionReference>,
    pub kind: WaitingOperationKind,
    pub domain: DomainName,
    /// When the request was made.
    pub since: Timestamp,
    /// The clause that forces or calls off the request once its time has passed, if it has one.
    pub limit: Option<WaitLimit>,
}

impl DomainState {
    /// Every request for an operation on this domain that still waits, the licensing request
    /// first, then each operator's in the order of its reference.
    pub fn waiting_operations(&self) -> Vec<WaitingOperation> {
        let Some(stopping) = self.stopping() else {
            return Vec::new();
        };
        let mut waiting = Vec::new();
        if let Some(LicensingStopReason::EphemeralExpired { expired_at }) = stopping.licensing {
            waiting.push(WaitingOperation {
                id: None,
                kind: WaitingOperationKind::Stop,
                domain: self.id.clone(),
                since: expired_at,
                limit: None,
            });
        }
        for (reference, request) in &stopping.operators {
            waiting.push(WaitingOperation {
                id: Some(reference.clone()),
                kind: WaitingOperationKind::Stop,
                domain: self.id.clone(),
                since: request.requested_at,
                limit: request.limit,
            });
        }
        waiting
    }
}

/// How an operator ends the wait of an operation by hand.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::EnumIter,
)]
pub enum OperationResolution {
    /// `CANCEL`: the request is withdrawn, and nothing is cut.
    Cancel,
    /// `ENFORCE`: the operation is forced through at once, and the work in its way is cut.
    Enforce,
}

impl OperationResolution {
    /// The keyword that asks for this resolution.
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Cancel => "CANCEL",
            Self::Enforce => "ENFORCE",
        }
    }
}

/// `CANCEL '<id>'` or `ENFORCE '<id>'`: ends the wait of the operation with that id now.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ResolveOperation {
    pub resolution: OperationResolution,
    /// The execution reference the waiting operation was requested under.
    pub operation: CommandExecutionReference,
}

/// `SHOW OPERATIONS`: every operation of the cluster that waits, and what it waits for.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ShowOperations;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use meticulous::ResultExt as _;

    use super::*;
    use crate::{
        DomainConfig, DomainPace, DomainStartPoint, DomainStatus, OperatorStopRequest, StopRequest,
    };

    fn running() -> DomainState {
        DomainState {
            labels: crate::EntityLabels::default(),
            id: DomainName::parse("orders").assured("orders is a valid domain name"),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 3,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        }
    }

    fn reference(value: &str) -> CommandExecutionReference {
        CommandExecutionReference::parse(value).assured("the test reference is valid")
    }

    #[test]
    fn a_running_domain_has_no_waiting_operation() {
        assert!(running().waiting_operations().is_empty());
    }

    #[test]
    fn a_stopping_domain_lists_every_request_until_it_is_withdrawn_or_the_stop_ends() {
        let mut state = running();
        let limit = Some(WaitLimit::Enforce {
            after: Duration::from_secs(5),
        });
        for (name, at, limit) in [("second", 20, limit), ("first", 10, None)] {
            state.request_stop(
                StopRequest::Operator {
                    reference: reference(name),
                    request: OperatorStopRequest {
                        requested_at: Timestamp::from_unix_nanos(at),
                        limit,
                    },
                },
                7,
            );
        }
        state.request_stop(
            StopRequest::Licensing(LicensingStopReason::EphemeralExpired {
                expired_at: Timestamp::from_unix_nanos(5),
            }),
            8,
        );
        let waiting = state.waiting_operations();
        let ids = waiting
            .iter()
            .map(|operation| operation.id.as_ref().map(|id| id.as_str().to_string()))
            .collect::<Vec<_>>();
        assert_eq!(
            ids,
            vec![None, Some("first".to_string()), Some("second".to_string())]
        );
        assert_eq!(waiting[0].since, Timestamp::from_unix_nanos(5));
        assert_eq!(waiting[1].since, Timestamp::from_unix_nanos(10));
        assert_eq!(waiting[2].limit, limit);

        state.withdraw_stop_request(&reference("first"));
        assert_eq!(state.waiting_operations().len(), 2);
        state.end_stop(crate::StopEnding::Completed);
        assert!(state.waiting_operations().is_empty());
    }
}
