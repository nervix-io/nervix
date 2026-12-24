//! The queue of what peers sent this node, between the transport that fills it and the application
//! that applies it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The order in which received envelopes reach the application, the bound on how many of
//!   them wait for it, and the marks that tell a caller once everything queued before them was
//!   applied.
//! - **Depends on.** The primitive boundary's bounded channel, one-shot answers and cancellation.
//! - **Must not know.** What an envelope carries, how the application applies it, or why a caller
//!   waits.
//!
//! A peer hears that its envelope arrived once the envelope has a place here, which is before the
//! application applied it. A caller that has to see the effect of everything peers were told had
//! arrived, such as the last question of a domain's stop, leaves a mark behind it and waits until
//! the application reaches that mark. An envelope carries nothing for the marks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use nervix_primitives::sync::{
    CancellationToken, DropGuard,
    mpsc::{self, error::TryRecvError},
    oneshot,
};
use nervix_recovery::{Discarded as _, NoReceiver as _};

use super::{ReceivedEnvelope, TransportError};

/// What one place in the queue holds.
#[expect(
    clippy::large_enum_variant,
    reason = "an envelope stays inline in its place rather than costing an allocation for every \
              frame a peer sends; only a stop's last question leaves a mark"
)]
#[derive(Debug)]
enum IncomingEntry {
    Envelope(ReceivedEnvelope),
    /// A caller waits until the application applied everything queued before this.
    Mark(oneshot::Sender<()>),
}

/// The transport's end of the queue.
#[derive(Debug, Clone)]
pub struct IncomingQueue {
    entries: mpsc::Sender<IncomingEntry>,
    /// Cancelled once the application's end is gone.
    ended: CancellationToken,
}

impl IncomingQueue {
    /// A queue with a place for `capacity` envelopes, and the end its application takes them from.
    pub(crate) fn with_capacity(capacity: usize) -> (Self, IncomingEnvelopes) {
        let (sender, receiver) = mpsc::channel(capacity);
        let ended = CancellationToken::new();
        let envelopes = IncomingEnvelopes {
            entries: receiver,
            _ended: ended.clone().drop_guard(),
        };
        let queue = Self {
            entries: sender,
            ended,
        };
        (queue, envelopes)
    }

    /// Queues `received` behind everything queued so far, waiting for a place. An application that
    /// closed its end is a definite refusal: this node is shutting down.
    pub(crate) async fn send(
        &self,
        received: ReceivedEnvelope,
    ) -> Result<(), Report<TransportError>> {
        self.entries
            .send(IncomingEntry::Envelope(received))
            .await
            .map_err(|_| Report::new(TransportError::ShuttingDown))
    }

    /// Whether the application closed its end.
    pub(crate) fn is_closed(&self) -> bool {
        self.entries.is_closed()
    }

    /// Waits until the application applied everything queued before this call.
    ///
    /// The mark waits for a place like an envelope, and the application drains the queue without
    /// waiting on the transport or on a caller, so both waits end. An application whose end is gone
    /// applies nothing more, so there is nothing left to wait for and the wait ends too.
    pub async fn wait_until_applied(&self) {
        let Ok(place) = self.entries.reserve().await else {
            return;
        };
        self.mark(place).await;
    }

    /// Puts a mark in its `place` and waits until the application reaches it.
    ///
    /// The application's end can go once the mark was given its place. The queue dropped what it
    /// held by then, and keeps a mark that comes after that unanswered for as long as the transport
    /// lives. So the wait watches the end itself beside the mark.
    async fn mark(&self, place: mpsc::Permit<'_, IncomingEntry>) {
        let (applied, answer) = oneshot::channel();
        place.send(IncomingEntry::Mark(applied));
        nervix_primitives::select! {
            biased;
            answered = answer => answered
                .discarded("a mark dropped unanswered went with the application's end"),
            () = self.ended.cancelled() => {}
        }
    }
}

/// The application's end of the queue: what peers sent this node, in the order the transport took
/// it in.
#[derive(Debug)]
pub struct IncomingEnvelopes {
    entries: mpsc::Receiver<IncomingEntry>,
    _ended: DropGuard,
}

impl IncomingEnvelopes {
    /// The next envelope, or `None` once the transport ended and everything it queued was taken.
    ///
    /// The application applies each envelope, or hands it on to the lane that applies it, before it
    /// calls this again. A call therefore says that everything taken before it was applied, which
    /// is what the marks it finds on its way are told. Dropping the call before it returns loses
    /// neither an envelope nor a mark.
    pub async fn recv(&mut self) -> Option<ReceivedEnvelope> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.entries.recv().await? {
                IncomingEntry::Envelope(received) => return Some(received),
                IncomingEntry::Mark(applied) => Self::reach(applied),
            }
        }
    }

    /// The next envelope if one is queued already, for an application that does not wait for one.
    /// It says as much about what was taken before it as [`Self::recv`] does.
    pub fn try_recv(&mut self) -> Result<ReceivedEnvelope, TryRecvError> {
        loop {
            match self.entries.try_recv()? {
                IncomingEntry::Envelope(received) => return Ok(received),
                IncomingEntry::Mark(applied) => Self::reach(applied),
            }
        }
    }

    /// Closes this end: the transport queues nothing more, and what is queued already can still be
    /// taken.
    pub fn close(&mut self) {
        self.entries.close();
    }

    fn reach(applied: oneshot::Sender<()>) {
        applied
            .send(())
            .means_peer_left("a caller waiting until received envelopes were applied");
    }
}

/// A queue that belongs to no transport, for a Shuttle check in which a task stands in for the
/// peers: a modeled check opens no socket.
#[cfg(feature = "shuttle")]
impl IncomingQueue {
    pub fn detached(capacity: usize) -> (Self, IncomingEnvelopes) {
        Self::with_capacity(capacity)
    }

    /// Queues `envelope` as one `peer` sent, waiting for a place.
    pub async fn receive(
        &self,
        peer: nervix_models::ClusterNodeName,
        envelope: super::Envelope,
    ) -> Result<(), Report<TransportError>> {
        let peer_addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0));
        self.send(ReceivedEnvelope::new(peer_addr, peer, envelope, None))
            .await
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;
