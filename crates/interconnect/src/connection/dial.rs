//! Finding the address one outbound pool connection dials.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How a registered peer endpoint is dialled through a resolved address, and the
//!   addresses one attempt tried.
//! - **Depends on.** The parent connection state's registered targets and peer resolver, the shared
//!   DNS setup budget, and the socket seam.
//! - **Must not know.** TLS, HTTP/2, or the operations a connection will carry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeSet, net::SocketAddr};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_dns::OperationBudget;
use nervix_models::NodeEndpoint;
use nervix_primitives::{net::TcpStream, time::timeout};
use tracing::debug;

use super::{ConnectionSlotKey, TransportState};
use crate::TransportError;

/// How the connections of one registered peer endpoint find the address they dial.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OutboundDial {
    /// Resolve the advertised endpoint again for every connection attempt.
    Advertised,
    /// Dial the one address a bootstrap exchange authenticated for the endpoint.
    Authenticated(SocketAddr),
}

/// One attempt of a pool slot to connect to its peer: the way it takes, and what it tried on it.
#[derive(Debug)]
pub(super) struct DialAttempt {
    way: DialWay,
    dialled: BTreeSet<SocketAddr>,
}

/// The way of one attempt to the address it dials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialWay {
    /// As the slot's endpoint is registered.
    Registered,
    /// To the address announced for the peer.
    Announced(SocketAddr),
}

impl DialAttempt {
    /// An attempt that dials the slot's endpoint as it is registered.
    pub(super) fn registered() -> Self {
        Self {
            way: DialWay::Registered,
            dialled: BTreeSet::new(),
        }
    }

    /// An attempt that dials the address announced for the slot's peer.
    pub(super) fn announced(address: SocketAddr) -> Self {
        Self {
            way: DialWay::Announced(address),
            dialled: BTreeSet::new(),
        }
    }

    /// The addresses the attempt tried to connect to. One that ended before its last address leaves
    /// the others out, and one whose endpoint did not resolve has none.
    pub(super) fn into_dialled(self) -> BTreeSet<SocketAddr> {
        self.dialled
    }
}

/// A TCP stream to one of an endpoint's addresses, and which address it reached.
pub(super) struct DialedStream {
    pub(super) stream: TcpStream,
    pub(super) addr: SocketAddr,
}

impl TransportState {
    /// Open a TCP stream to the slot's peer within `budget`, the way `attempt` takes, and leave in
    /// it which addresses were tried.
    ///
    /// The addresses are tried in order, each within an equal share of what remains of the budget,
    /// so an address that cannot connect leaves time for the next.
    pub(super) async fn dial(
        &self,
        key: &ConnectionSlotKey,
        attempt: &mut DialAttempt,
        budget: &OperationBudget,
    ) -> Result<DialedStream, Report<TransportError>> {
        let registered = self.current_dial(key)?;
        let addresses = match attempt.way {
            DialWay::Registered => self.registered_addresses(key, registered, budget).await?,
            DialWay::Announced(address) => vec![address],
        };
        let mut last_failure = None;
        for turn in budget.attempts(&addresses) {
            nervix_primitives::task::consume_budget().await;
            let addr = turn.address;
            let share = turn.budget;
            attempt.dialled.insert(addr);
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(share, TcpStream::connect(addr))
            )
            .await
            {
                Ok(Ok(stream)) => {
                    return Ok(DialedStream { stream, addr });
                }
                Ok(Err(error)) => {
                    debug!(%error, endpoint = %key.endpoint, %addr, "interconnect address refused");
                    last_failure = Some(TransportError::Io(error));
                }
                Err(_) => {
                    debug!(endpoint = %key.endpoint, %addr, "interconnect address did not connect");
                    last_failure = Some(TransportError::ConnectionSetupTimeout {
                        peer: NodeEndpoint::from(addr),
                        timeout: share,
                    });
                }
            }
        }
        let last_failure = last_failure.assured("a resolved endpoint has at least one address");
        Err(Report::new(last_failure))
    }

    /// The addresses the slot's endpoint is dialled at as `dial` registers it, in the order they are
    /// tried.
    ///
    /// An advertised endpoint is resolved again for every attempt, so an expired DNS answer is
    /// replaced before the transport dials, and the lookup spends the same setup budget as the
    /// connection.
    async fn registered_addresses(
        &self,
        key: &ConnectionSlotKey,
        dial: OutboundDial,
        budget: &OperationBudget,
    ) -> Result<Vec<SocketAddr>, Report<TransportError>> {
        let resolved = match dial {
            OutboundDial::Authenticated(addr) => return Ok(vec![addr]),
            OutboundDial::Advertised => {
                self.resolver
                    .resolve(key.endpoint.host(), key.endpoint.port(), budget.lookup())
                    .await
            }
        };
        match resolved {
            Ok(addresses) => Ok(addresses),
            Err(report) => {
                let failure = report.current_context().failure();
                Err(report.change_context(TransportError::Resolution {
                    endpoint: key.endpoint.clone(),
                    failure,
                }))
            }
        }
    }

    /// How the slot's endpoint is dialled now. A slot whose endpoint has been replaced or removed is
    /// being cancelled, and its attempt ends here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    fn current_dial(
        &self,
        key: &ConnectionSlotKey,
    ) -> Result<OutboundDial, Report<TransportError>> {
        let targets = self.targets.load();
        let current = targets.get(&key.node_id);
        let Some(current) = current else {
            return Err(Report::new(TransportError::Closed(key.endpoint.clone())));
        };
        if current.endpoint != key.endpoint {
            return Err(Report::new(TransportError::Closed(key.endpoint.clone())));
        }
        Ok(current.dial)
    }
}
