//! Unsolicited server messages about the server and the session itself: notices, leadership and
//! the end of the session.

use error_stack::Report;
use nervix_models::{
    ClusterNodeName, FailedErrorClass, MessageErrorClass, RejectedErrorClass, ReportedError,
};

use crate::{
    codec::{
        Decoder, EncodedUnion, Encoder, UndeclaredEnumValue, WireDecodeError, WireEncodeError,
        wire_enum,
    },
    common::{LeaderRedirect, NodeEndpoints, decode_node_ref, encode_node_ref},
    frame::{EncodedFrame, ServerFrame},
    limits::SessionLimits,
    server::finish_server_message,
    wire,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NoticeLevel {
    Info,
    Warning,
    Error,
}

wire_enum!(ALL_NOTICE_LEVELS: NoticeLevel => wire::NoticeLevel { Info, Warning, Error });

/// What a notice reports, so a reader routes it without reading its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NoticeKind {
    /// A node of the serving node's live set joined, left, or became a new incarnation.
    Membership,
    /// A Raft transition of the serving node, or a membership operation it proposes as leader.
    Leadership,
    /// A committed cluster-parameter revision the serving node installed.
    ClusterParameters,
    /// A failure the runtime of the serving node, or of another node, recovered from.
    Runtime,
    /// A control-plane failure the serving node recovered from.
    ControlPlane,
    /// A licensing lifecycle observation or policy warning.
    Licensing,
}

wire_enum!(ALL_NOTICE_KINDS: NoticeKind => wire::NoticeKind {
    Membership,
    Leadership,
    ClusterParameters,
    Runtime,
    ControlPlane,
    Licensing,
});

/// Every error class, which the session's own tests enumerate.
#[cfg(test)]
pub(crate) const ALL_ERROR_CLASSES: &[MessageErrorClass] = &MessageErrorClass::ALL;

impl From<MessageErrorClass> for wire::ErrorClass {
    fn from(class: MessageErrorClass) -> Self {
        match class {
            MessageErrorClass::Rejected(RejectedErrorClass::Codec) => Self::Codec,
            MessageErrorClass::Rejected(RejectedErrorClass::Validation) => Self::Validation,
            MessageErrorClass::Rejected(RejectedErrorClass::Evaluation) => Self::Evaluation,
            MessageErrorClass::Rejected(RejectedErrorClass::Limit) => Self::Limit,
            MessageErrorClass::Rejected(RejectedErrorClass::DestinationLimit) => {
                Self::DestinationLimit
            }
            MessageErrorClass::Rejected(RejectedErrorClass::Refused) => Self::Refused,
            MessageErrorClass::Failed(FailedErrorClass::Unavailable) => Self::Unavailable,
            MessageErrorClass::Failed(FailedErrorClass::Throttled) => Self::Throttled,
            MessageErrorClass::Failed(FailedErrorClass::Timeout) => Self::Timeout,
            MessageErrorClass::Failed(FailedErrorClass::Interrupted) => Self::Interrupted,
            MessageErrorClass::Failed(FailedErrorClass::Internal) => Self::Internal,
        }
    }
}

impl TryFrom<wire::ErrorClass> for MessageErrorClass {
    type Error = Report<UndeclaredEnumValue>;

    fn try_from(wire: wire::ErrorClass) -> Result<Self, Report<UndeclaredEnumValue>> {
        match wire {
            wire::ErrorClass::Codec => Ok(Self::CODEC),
            wire::ErrorClass::Validation => Ok(Self::VALIDATION),
            wire::ErrorClass::Evaluation => Ok(Self::EVALUATION),
            wire::ErrorClass::Limit => Ok(Self::LIMIT),
            wire::ErrorClass::DestinationLimit => Ok(Self::DESTINATION_LIMIT),
            wire::ErrorClass::Refused => Ok(Self::REFUSED),
            wire::ErrorClass::Unavailable => Ok(Self::UNAVAILABLE),
            wire::ErrorClass::Throttled => Ok(Self::THROTTLED),
            wire::ErrorClass::Timeout => Ok(Self::TIMEOUT),
            wire::ErrorClass::Interrupted => Ok(Self::INTERRUPTED),
            wire::ErrorClass::Internal => Ok(Self::INTERNAL),
            undeclared => Err(Report::new(UndeclaredEnumValue {
                value: undeclared.0,
            })),
        }
    }
}

/// A server condition worth an operator's attention that belongs to no request: display text, with
/// the level it is shown at and the kind of event it reports, and, on a `Runtime` notice about an
/// error of a graph node, that error's class and node as typed fields a reader routes by instead of
/// the text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerNotice {
    pub level: NoticeLevel,
    pub kind: NoticeKind,
    pub message: String,
    pub error: Option<ReportedError>,
}

impl ServerNotice {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let message = encoder.text("ServerNotice.message", &self.message)?;
        let error = match &self.error {
            Some(error) => {
                let node = encode_node_ref(&mut encoder, &error.node)?;
                Some(wire::NoticeError::create(
                    encoder.fbb(),
                    &wire::NoticeErrorArgs {
                        class: Some(error.class.into()),
                        node: Some(node),
                    },
                ))
            }
            None => None,
        };
        let notice = wire::ServerNotice::create(
            encoder.fbb(),
            &wire::ServerNoticeArgs {
                level: Some(self.level.into()),
                kind: Some(self.kind.into()),
                message: Some(message),
                error,
            },
        );
        finish_server_message(
            encoder,
            EncodedUnion::new(wire::ServerBody::ServerNotice, notice),
        )
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        notice: wire::ServerNotice<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let level = decoder.required_enumeration("ServerNotice.level", notice.level())?;
        let kind = decoder.required_enumeration("ServerNotice.kind", notice.kind())?;
        let message = decoder.text("ServerNotice.message", notice.message())?;
        let error = match notice.error() {
            Some(error) => Some(ReportedError {
                class: decoder.required_enumeration("NoticeError.class", error.class())?,
                node: decode_node_ref(decoder, error.node())?,
            }),
            None => None,
        };
        Ok(Self {
            level,
            kind,
            message,
            error,
        })
    }
}

/// Which node leads the cluster, as the serving node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Leadership {
    /// The node serving this session leads.
    ServingNode(ClusterNodeName),
    /// Another node leads.
    Remote(NodeEndpoints),
    /// No leader is known, for example during an election.
    Unknown,
}

/// Leadership as the serving node observed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeadershipObserved {
    pub leadership: Leadership,
}

/// The serving leader has confirmed its write lease after a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaderWriteReady;

impl LeaderWriteReady {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let ready = wire::LeaderWriteReady::create(encoder.fbb(), &wire::LeaderWriteReadyArgs {});
        finish_server_message(
            encoder,
            EncodedUnion::new(wire::ServerBody::LeaderWriteReady, ready),
        )
    }
}

impl LeadershipObserved {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let leadership = match &self.leadership {
            Leadership::ServingNode(node) => {
                let node = encoder.text("LeaderIsServingNode.node", node.as_str())?;
                let serving = wire::LeaderIsServingNode::create(
                    encoder.fbb(),
                    &wire::LeaderIsServingNodeArgs { node: Some(node) },
                );
                EncodedUnion::new(wire::Leadership::LeaderIsServingNode, serving)
            }
            Leadership::Remote(leader) => {
                let leader = leader.encode(&mut encoder)?;
                let remote = wire::LeaderIsRemote::create(
                    encoder.fbb(),
                    &wire::LeaderIsRemoteArgs {
                        leader: Some(leader),
                    },
                );
                EncodedUnion::new(wire::Leadership::LeaderIsRemote, remote)
            }
            Leadership::Unknown => EncodedUnion::new(
                wire::Leadership::LeaderUnknown,
                wire::LeaderUnknown::create(encoder.fbb(), &wire::LeaderUnknownArgs {}),
            ),
        };
        let observed = wire::LeadershipObserved::create(
            encoder.fbb(),
            &wire::LeadershipObservedArgs {
                leadership_type: leadership.discriminant,
                leadership: Some(leadership.value),
            },
        );
        finish_server_message(
            encoder,
            EncodedUnion::new(wire::ServerBody::LeadershipObserved, observed),
        )
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        observed: wire::LeadershipObserved<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        if let Some(serving) = observed.leadership_as_leader_is_serving_node() {
            let node = decoder.name("LeaderIsServingNode.node", serving.node())?;
            return Ok(Self {
                leadership: Leadership::ServingNode(node),
            });
        }
        if let Some(remote) = observed.leadership_as_leader_is_remote() {
            let leader = NodeEndpoints::decode(decoder, remote.leader())?;
            return Ok(Self {
                leadership: Leadership::Remote(leader),
            });
        }
        match observed.leadership_type() {
            wire::Leadership::LeaderUnknown => Ok(Self {
                leadership: Leadership::Unknown,
            }),
            undeclared => Err(decoder.unknown_union("LeadershipObserved.leadership", undeclared.0)),
        }
    }
}

/// Why the server ends a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEndReason {
    ServerShuttingDown,
    /// The account's credential was superseded. Any further use requires a fresh sign-in.
    AuthenticationRevoked,
    /// The session needs the cluster leader, which is not the serving node.
    LeaderRedirect(LeaderRedirect),
    /// The client broke the protocol.
    ProtocolViolated {
        message: String,
    },
}

/// The server is ending the session. No reply follows for any request still in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEnding {
    pub reason: SessionEndReason,
}

impl SessionEnding {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let reason = match &self.reason {
            SessionEndReason::ServerShuttingDown => EncodedUnion::new(
                wire::SessionEndReason::ServerShuttingDown,
                wire::ServerShuttingDown::create(encoder.fbb(), &wire::ServerShuttingDownArgs {}),
            ),
            SessionEndReason::AuthenticationRevoked => EncodedUnion::new(
                wire::SessionEndReason::AuthenticationRevoked,
                wire::AuthenticationRevoked::create(
                    encoder.fbb(),
                    &wire::AuthenticationRevokedArgs {},
                ),
            ),
            SessionEndReason::LeaderRedirect(redirect) => {
                let redirect = redirect.encode(&mut encoder)?;
                EncodedUnion::new(wire::SessionEndReason::LeaderRedirect, redirect)
            }
            SessionEndReason::ProtocolViolated { message } => {
                let message = encoder.text("ProtocolViolated.message", message)?;
                let violated = wire::ProtocolViolated::create(
                    encoder.fbb(),
                    &wire::ProtocolViolatedArgs {
                        message: Some(message),
                    },
                );
                EncodedUnion::new(wire::SessionEndReason::ProtocolViolated, violated)
            }
        };
        let ending = wire::SessionEnding::create(
            encoder.fbb(),
            &wire::SessionEndingArgs {
                reason_type: reason.discriminant,
                reason: Some(reason.value),
            },
        );
        finish_server_message(
            encoder,
            EncodedUnion::new(wire::ServerBody::SessionEnding, ending),
        )
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        ending: wire::SessionEnding<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        if let Some(redirect) = ending.reason_as_leader_redirect() {
            let redirect = LeaderRedirect::decode(decoder, redirect)?;
            return Ok(Self {
                reason: SessionEndReason::LeaderRedirect(redirect),
            });
        }
        if let Some(violated) = ending.reason_as_protocol_violated() {
            let message = decoder.text("ProtocolViolated.message", violated.message())?;
            return Ok(Self {
                reason: SessionEndReason::ProtocolViolated { message },
            });
        }
        match ending.reason_type() {
            wire::SessionEndReason::ServerShuttingDown => Ok(Self {
                reason: SessionEndReason::ServerShuttingDown,
            }),
            wire::SessionEndReason::AuthenticationRevoked => Ok(Self {
                reason: SessionEndReason::AuthenticationRevoked,
            }),
            undeclared => Err(decoder.unknown_union("SessionEnding.reason", undeclared.0)),
        }
    }
}
