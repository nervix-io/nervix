//! The refused opens of one exchange that wait for the server to announce they can be sent again.
//!
//! Layer: edges.
//!
//! - **Owns.** The waiters of the producer, consumer and subscription opens an exchange refused
//!   with an announced recovery, keyed by the kind of open and the request the server refused, and
//!   routing each announcement to the waiter it names.
//! - **Depends on.** The wire contract's refused-open announcement and request identities.
//! - **Must not know.** What a waiter sends once the announcement arrives, or how the exchange
//!   that holds the registry is locked, read or ended.
//!
//! A waiter registers before its open's frame is sent, so an announcement can never arrive before
//! its waiter. An announcement names a request a session never reuses, so it reaches only the open
//! it names, and at most once: the registry hands the waiter its announcement and forgets it. An
//! announcement no waiter waits for, because the open was withdrawn or its restoration ended, is
//! dropped; it only ever means that the open can be sent again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use ahash::HashMap;
use nervix_client_wire::{RefusedOpenAvailable, RefusedOpenKind, RequestId};
use nervix_primitives::sync::oneshot;
use nervix_recovery::{Discarded as _, NoReceiver as _};

/// The opens of one exchange that wait for the server's announcement. Each waiter is keyed by the
/// kind of open and its request, so an announcement reaches only an open of the kind it names.
#[derive(Default)]
pub(crate) struct RefusedOpenWaiters {
    waiters: HashMap<(RefusedOpenKind, RequestId), oneshot::Sender<()>>,
}

impl RefusedOpenWaiters {
    /// Registers the waiter of the open `request_id` sends. Its receiver completes when the server
    /// announces the open can be sent again, and fails when the registry is dropped with its
    /// exchange.
    pub(crate) fn register(
        &mut self,
        kind: RefusedOpenKind,
        request_id: RequestId,
    ) -> oneshot::Receiver<()> {
        let (announce, announced) = oneshot::channel();
        self.waiters
            .insert((kind, request_id), announce)
            .discarded("an exchange hands each request identity out once, so no waiter holds it");
        announced
    }

    /// Removes the waiter of `request_id`, whose open no longer waits for an announcement.
    pub(crate) fn withdraw(&mut self, kind: RefusedOpenKind, request_id: RequestId) {
        self.waiters
            .remove(&(kind, request_id))
            .discarded("a waiter that was announced was already removed");
    }

    /// Hands the announcement to the waiter of the open it names.
    pub(crate) fn announce(&mut self, available: RefusedOpenAvailable) {
        let Some(waiter) = self.waiters.remove(&(available.kind, available.request_id)) else {
            // The open's restoration ended or was refused again under another request.
            return;
        };
        waiter
            .send(())
            .means_peer_left("a refused open that stopped waiting for its announcement");
    }

    /// How many opens wait for an announcement.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.waiters.len()
    }
}
