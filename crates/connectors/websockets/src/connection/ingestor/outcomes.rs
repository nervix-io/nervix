//! What a server's answers mean for the connection they end.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The answers of a server that end a connection or its opening: an upgrade refused with
//!   an HTTP status, a failure of TLS and a peer's Close, and the failure the host is told of after
//!   one.
//! - **Depends on.** The outcomes the connection entity declares, the ingestor contract's failures
//!   and the WebSocket driver's status and close codes.
//! - **Must not know.** How an answer is read, what a close replies, how the host waits after a
//!   failure, or what a signaling protocol declares of the messages it rejects.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_connector::{IngestorConnector as _, IngestorError};
use nervix_models::{
    ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode, WEBSOCKETS_TLS_FAILURE,
};
use tokio_tungstenite::tungstenite::{http::StatusCode, protocol::frame::coding::CloseCode};

use super::{WEBSOCKETS, WebsocketsConnectionIngestor};
use crate::WebsocketSignalingError;

/// An answer of the server that ended a connection, or the opening of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ServerAnswer {
    /// The HTTP status of an answer other than `101 Switching Protocols` to the opening upgrade.
    RefusedUpgrade(StatusCode),
    /// TLS with the server failed.
    TlsFailure,
    /// The status code of the peer's Close.
    Closed(CloseCode),
}

impl ServerAnswer {
    /// The answer a failed signaling handshake ended with, when its peer closed the connection with
    /// a status. A message the protocol's own matchers reject is the protocol's to declare, and no
    /// answer of the transport.
    pub(super) fn of_signaling(failure: &WebsocketSignalingError) -> Option<Self> {
        match failure {
            WebsocketSignalingError::PeerClosed { code, .. } => Some(Self::Closed(*code)),
            WebsocketSignalingError::Send(_)
            | WebsocketSignalingError::Receive(_)
            | WebsocketSignalingError::SendProgram { .. }
            | WebsocketSignalingError::SendEncode { .. }
            | WebsocketSignalingError::SendTooLarge { .. }
            | WebsocketSignalingError::Rejected { .. }
            | WebsocketSignalingError::Capture { .. }
            | WebsocketSignalingError::CaptureNotObject { .. }
            | WebsocketSignalingError::Timeout { .. }
            | WebsocketSignalingError::PeerClosedWithoutStatus
            | WebsocketSignalingError::Ended => None,
        }
    }

    /// The answer as the entity's declaration names it, where it can name it: the declaration's
    /// numbers from 1000 are close codes, and a code no endpoint may send names no close.
    fn code(self) -> Option<ExternalResponseCode<'static>> {
        match self {
            Self::RefusedUpgrade(status) => {
                Some(ExternalResponseCode::Number(status.as_u16().into()))
            }
            Self::TlsFailure => Some(ExternalResponseCode::Code(WEBSOCKETS_TLS_FAILURE)),
            Self::Closed(code) => {
                if !code.is_allowed() {
                    return None;
                }
                Some(ExternalResponseCode::Number(u16::from(code).into()))
            }
        }
    }

    /// What the entity declares this answer means. An answer it declares nothing for is transient.
    pub(super) fn outcome(self) -> ConnectorOutcome {
        let Some(code) = self.code() else {
            return ConnectorOutcome::Transient;
        };
        let declared = nervix_models::IngestorEntityCapabilities::external_outcomes_of(
            WebsocketsConnectionIngestor::KIND,
        );
        match ExternalOutcomeDeclaration::outcome_of(declared, code) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// The failure of `operation` after this answer, which only an operator's change ends where the
    /// entity declares the answer a misconfiguration.
    pub(super) fn failure_of(self, operation: IngestorError) -> IngestorError {
        match self.outcome() {
            ConnectorOutcome::Misconfiguration => IngestorError::Misconfigured {
                connector: WEBSOCKETS.keyword(),
            },
            // A connection reads and sends no record its server could reject.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => operation,
        }
    }
}
