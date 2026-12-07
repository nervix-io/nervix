//! The attempts to open one connection, and the failure they end with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Why each attempt to open a connection at one of the endpoint's addresses failed, with
//!   the answer the server ended it with, and which of them the opening ends with.
//! - **Depends on.** The server's answers and their declared outcomes, the ingestor contract's
//!   failures and elapsed deadline, rustls and the WebSocket driver's errors.
//! - **Must not know.** How a host is resolved, an address dialled or a handshake read, or how the
//!   host waits after a failed opening.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{io, net::SocketAddr, time::Duration};

use error_stack::Report;
use nervix_connector::{DeadlineElapsed, IngestorError};
use nervix_models::ConnectorOutcome;
use thiserror::Error;
use tokio_tungstenite::tungstenite::{Error as WebsocketError, error::TlsError, http::StatusCode};

use super::{WEBSOCKETS, outcomes::ServerAnswer};

/// Why TLS with the server failed.
#[derive(Debug, Error)]
pub(super) enum TlsFailure {
    /// The TLS handshake, or the alert the server ended it with.
    #[error("{0}")]
    Handshake(rustls::Error),
    /// The endpoint's host is no name a certificate can carry.
    #[error("the endpoint's host is no name a certificate can carry")]
    ServerName,
    /// Another TLS failure the driver reports.
    #[error("{0}")]
    Driver(TlsError),
}

/// Why an attempt to open the connection at one address failed.
///
/// The failure says which address, and what ended it, so a status that shows only the deepest cause
/// of a report shows both.
#[derive(Debug, Error)]
pub(super) enum AttemptFailure {
    /// The server answered the upgrade with a status other than `101 Switching Protocols`.
    #[error("the WebSocket endpoint at {address} refused the upgrade with HTTP status {status}")]
    RefusedUpgrade {
        address: SocketAddr,
        status: StatusCode,
    },
    /// TLS with the server failed.
    #[error("TLS with the WebSocket endpoint at {address} failed: {failure}")]
    Tls {
        address: SocketAddr,
        failure: TlsFailure,
    },
    /// The connection could not be made, broke while it opened, or answered with no upgrade.
    #[error("opening a connection to the WebSocket endpoint at {address} failed: {failure}")]
    Transport {
        address: SocketAddr,
        failure: Box<WebsocketError>,
    },
    /// The attempt ran out of its share of the client's `connect_timeout_ms`.
    #[error("the WebSocket endpoint at {address} opened no connection within {budget:?}")]
    TimedOut {
        address: SocketAddr,
        budget: Duration,
    },
}

impl AttemptFailure {
    /// The failure `error` ended the attempt to open a connection at `address` with.
    pub(super) fn of(address: SocketAddr, error: WebsocketError) -> Self {
        match error {
            WebsocketError::Http(answer) => Self::RefusedUpgrade {
                address,
                status: answer.status(),
            },
            WebsocketError::Tls(failure) => Self::Tls {
                address,
                failure: TlsFailure::of(failure),
            },
            WebsocketError::Io(error) => match TlsFailure::beneath(&error) {
                Some(failure) => Self::Tls { address, failure },
                None => Self::transport(address, WebsocketError::Io(error)),
            },
            error => Self::transport(address, error),
        }
    }

    fn transport(address: SocketAddr, failure: WebsocketError) -> Self {
        Self::Transport {
            address,
            failure: Box::new(failure),
        }
    }

    /// The answer of the server this attempt ended with, when it had one to end with.
    fn answer(&self) -> Option<ServerAnswer> {
        match self {
            Self::RefusedUpgrade { status, .. } => Some(ServerAnswer::RefusedUpgrade(*status)),
            Self::Tls { .. } => Some(ServerAnswer::TlsFailure),
            Self::Transport { .. } | Self::TimedOut { .. } => None,
        }
    }

    /// Whether only an operator repairs what this attempt met.
    fn is_misconfiguration(&self) -> bool {
        match self.answer() {
            Some(answer) => answer.outcome() == ConnectorOutcome::Misconfiguration,
            None => false,
        }
    }
}

impl TlsFailure {
    /// The failure the driver's TLS error reports.
    fn of(error: TlsError) -> Self {
        match error {
            TlsError::InvalidDnsName => Self::ServerName,
            TlsError::Rustls(error) => Self::Handshake(error),
            error => Self::Driver(error),
        }
    }

    /// The TLS failure `error` carries: the handshake, and any read the peer's alert ends, report
    /// the rustls failure inside an I/O error. An I/O error without one is the network's.
    fn beneath(error: &io::Error) -> Option<Self> {
        let cause = error.get_ref()?;
        let failure = cause.downcast_ref::<rustls::Error>()?;
        Some(Self::Handshake(failure.clone()))
    }
}

/// The failed attempts of one opening, in the order they were made.
#[derive(Debug, Default)]
pub(super) struct FailedAttempts {
    attempts: Vec<AttemptFailure>,
}

impl FailedAttempts {
    pub(super) fn push(&mut self, failure: AttemptFailure) {
        self.attempts.push(failure);
    }

    /// Why the opening failed, for a resume that connected nowhere.
    ///
    /// An attempt an operator has to repair decides it, whatever the others met: a server that
    /// refuses the client's access refuses it at every address, and an address that failed for
    /// another reason says nothing of it. Otherwise the deadline does, where the attempts ran out of
    /// it, or else the last of them. The other attempts stay attached.
    pub(super) fn into_report(mut self, elapsed: Option<DeadlineElapsed>) -> Report<IngestorError> {
        let resume = IngestorError::Resume {
            connector: WEBSOCKETS.keyword(),
        };
        let decisive = self
            .attempts
            .iter()
            .position(AttemptFailure::is_misconfiguration);
        let report = if let Some(position) = decisive {
            let refused = self.attempts.remove(position);
            Report::new(refused).change_context(IngestorError::Misconfigured {
                connector: WEBSOCKETS.keyword(),
            })
        } else if let Some(elapsed) = elapsed {
            Report::new(elapsed).change_context(resume)
        } else {
            match self.attempts.pop() {
                Some(last) => Report::new(last).change_context(resume),
                None => Report::new(resume),
            }
        };
        self.attach_others(report)
    }

    fn attach_others(self, mut report: Report<IngestorError>) -> Report<IngestorError> {
        for failure in self.attempts {
            report = report.attach_printable(failure);
        }
        report
    }
}
