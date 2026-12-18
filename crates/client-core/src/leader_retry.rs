//! The session announcements that let a refused request be sent again.
//!
//! Layer: edges.
//! - **Owns.** A request's observations of usable leadership, write readiness and exchange end.
//! - **Depends on.** The client exchange's watches, leader routing and session recovery.
//! - **Must not know.** What the request does or how the caller chooses its deadline.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use nervix_client_wire::Leadership;
use nervix_primitives::{sync::watch, time::Instant};
use url::Url;

use crate::{
    Client, ClientError,
    client::{RecoveryDeadline, RecoveryMode, SessionRecovery},
    outcome::LeaderRetryCause,
};

/// The announcements received on one exchange. Each attempt subscribes without taking the
/// exchange's request registry lock.
#[derive(Clone)]
pub(crate) struct LeadershipAnnouncements {
    leadership: watch::Sender<Option<Leadership>>,
    write_ready: watch::Sender<()>,
}

impl LeadershipAnnouncements {
    pub(crate) fn new() -> Self {
        Self {
            leadership: watch::channel(None).0,
            write_ready: watch::channel(()).0,
        }
    }

    pub(crate) fn observe(&self, ending: &watch::Receiver<()>) -> LeaderRetry {
        LeaderRetry {
            leadership: self.leadership.subscribe(),
            write_ready: self.write_ready.subscribe(),
            ending: ending.clone(),
        }
    }

    pub(crate) fn publish_leadership(&self, observed: Leadership) {
        self.leadership.send_replace(Some(observed));
    }

    pub(crate) fn publish_write_readiness(&self) {
        self.write_ready.send_replace(());
    }
}

/// Subscribed before sending a request. A new announcement is retained even while the request
/// waits for its refusal, and the exchange ending is retained even if a replacement opens.
pub(crate) struct LeaderRetry {
    leadership: watch::Receiver<Option<Leadership>>,
    write_ready: watch::Receiver<()>,
    ending: watch::Receiver<()>,
}

#[derive(Debug)]
enum RetryRoute {
    ServingNode,
    Remote(Url),
    ExchangeEnded,
}

impl LeaderRetry {
    async fn route(&mut self, cause: LeaderRetryCause) -> RetryRoute {
        let Self {
            leadership,
            write_ready,
            ending,
        } = self;
        if ending.has_changed().is_err() {
            return RetryRoute::ExchangeEnded;
        }
        if let LeaderRetryCause::UnknownOutcome = cause
            && matches!(write_ready.has_changed(), Ok(false))
            && let Some(Leadership::Remote(leader)) = leadership.borrow().as_ref()
            && let Some(uri) = &leader.grpc_uri
        {
            return RetryRoute::Remote(uri.clone());
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                _ = ending.changed() => return RetryRoute::ExchangeEnded,
                observed = leadership.changed() => {
                    if observed.is_err() {
                        return RetryRoute::ExchangeEnded;
                    }
                    let observed = leadership.borrow_and_update();
                    match observed.as_ref() {
                        Some(Leadership::ServingNode(_)) => return RetryRoute::ServingNode,
                        Some(Leadership::Remote(leader)) => {
                            if let Some(uri) = &leader.grpc_uri {
                                return RetryRoute::Remote(uri.clone());
                            }
                        }
                        Some(Leadership::Unknown) | None => {}
                    }
                }
                ready = write_ready.changed() => {
                    return if ready.is_ok() {
                        RetryRoute::ServingNode
                    } else {
                        RetryRoute::ExchangeEnded
                    };
                }
            }
        }
    }

    /// Waits for a usable announcement, or for the transport to end. The caller owns the call's
    /// deadline and cancellation, and keeps the same identity when it sends again.
    pub(crate) async fn resume(
        &mut self,
        client: &Client,
        deadline: RecoveryDeadline,
        recovery: RecoveryMode,
        cause: LeaderRetryCause,
    ) -> error_stack::Result<bool, ClientError> {
        let retrying = async {
            match self.route(cause).await {
                RetryRoute::ServingNode => Ok(true),
                RetryRoute::Remote(uri) => {
                    if let RecoveryMode::TransportOnlyIfClosed = recovery {
                        client.redirect_transport(&uri).await?;
                    } else {
                        Box::pin(client.follow_leader(&uri, deadline)).await?;
                    }
                    Ok(true)
                }
                RetryRoute::ExchangeEnded => {
                    let recovered = Box::pin(client.recover_session(recovery, deadline)).await?;
                    Ok(matches!(recovered, SessionRecovery::Ready))
                }
            }
        };
        let deadline_at = deadline.gives_up_at(&client.inner.connector);
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds an announcement wait by the call's retry budget",
            nervix_primitives::time::timeout_at(deadline_at, retrying)
        )
        .await
        .map_err(|_| Report::new(ClientError::RetryDeadline))?
    }

    /// Uses the remaining time allowed for a streamed call to regain a leader. Time spent
    /// successfully streaming its archive does not spend this budget.
    pub(crate) async fn resume_stream(
        &mut self,
        client: &Client,
        remaining: &mut Duration,
        cause: LeaderRetryCause,
    ) -> error_stack::Result<bool, ClientError> {
        let ends_at = Instant::now() + *remaining;
        let deadline = RecoveryDeadline::Call(ends_at);
        let resumed = self
            .resume(client, deadline, RecoveryMode::IfClosed, cause)
            .await;
        *remaining = ends_at
            .checked_duration_since(Instant::now())
            .unwrap_or_default();
        resumed
    }
}

impl Client {
    pub(crate) async fn observe_leader_retry(&self) -> LeaderRetry {
        let exchange = self.inner.exchange.lock().await;
        exchange.observe_leader_retry()
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;
