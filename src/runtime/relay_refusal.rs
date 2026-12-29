//! Why a relay did not take a batch, and the rows it gives back.
//!
//! Layer: data plane.
//! - **Owns.** The typed cause of a refused relay dispatch and the refused rows that travel back
//!   with it to the code that dispatched them.
//! - **Depends on.** Relay batches and the acknowledgement shares their rows hold.
//! - **Must not know.** Which node dispatched the batch, or how that node reports the failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "owns the cause a refused relay dispatch carries back"
    )
)]

use error_stack::Report;
use meticulous::OptionExt as _;
use thiserror::Error;

use super::{RelayRecordBatch, remote_dispatch::RemoteDispatchError};
use crate::runtime_ack::AckSet;

/// The outcome of handing a batch to a relay: every row taken, or the rows the relay did not take
/// and why.
pub(in crate::runtime) type RelayDispatchResult = Result<(), Box<RelayRejection>>;

/// Why a relay did not take a batch.
///
/// The refusal is decided where the delivery fails and travels back with the refused rows, so the
/// node that dispatched them reports it beneath its own failure. A refusal that answers the rows'
/// shares answers them with this description as the reason.
#[derive(Debug, Error)]
pub(in crate::runtime) enum RelayRefusal {
    #[error("runtime consumer unavailable for attached delivery")]
    AttachedConsumerUnavailable,
    #[error("no attached consumer of the relay runs on the node the batch was routed to")]
    NoAttachedConsumerOnNode,
    #[error("a consumer of the relay has no assigned node")]
    ConsumerUnplaced,
    #[error("relay owner buffer is unavailable")]
    OwnerBufferUnavailable,
    #[error("relay partition routing changed before routed delivery")]
    PartitionRoutingChangedBeforeRoutedDelivery,
    #[error("the batch's relay partition cannot be resolved")]
    Partition,
    #[error("relay producer lifetime ended")]
    ProducerLifetimeEnded,
    #[error("relay channel was retired")]
    ChannelRetired,
    #[error("relay channel lifetime ended")]
    ChannelLifetimeEnded,
    #[error("relay service lifetime ended")]
    ServiceLifetimeEnded,
    #[error("relay owner is unavailable")]
    OwnerUnavailable,
    #[error("remote dispatcher is unavailable for relay owner delivery")]
    OwnerDispatcherUnavailable,
    #[error("remote dispatcher unavailable for attached delivery")]
    RemoteDispatcherUnavailable,
    #[error("could not store the acknowledgements of a delivery to another node")]
    RemoteAcknowledgements,
    #[error("could not encode a delivery to another node")]
    RemoteEncoding,
    #[error("a delivery to another node was not admitted")]
    RemoteAdmission,
    #[error("this branch holds no part of the relay")]
    MissingBranchPart,
    #[error(
        "another node has gone on from an earlier copy of the state the relay's rows end in here"
    )]
    StateLeftBehind,
    #[cfg(feature = "testing")]
    #[error("the fault injector refused the forward")]
    InjectedForwardRefusal,
}

/// The rows a relay did not take, with the cause.
#[derive(Debug)]
pub(in crate::runtime) struct RelayRejection {
    /// The rows the relay did not take: the whole batch, or the suffix it left after it took a
    /// prefix.
    pub(in crate::runtime) rows: RelayRecordBatch,
    /// Why the relay did not take them.
    pub(in crate::runtime) cause: Report<RelayRefusal>,
}

impl RelayRejection {
    /// The rows a relay did not take for `cause`. Whoever refused them has answered their shares
    /// as the refusal requires.
    pub(in crate::runtime) fn new(
        rows: RelayRecordBatch,
        cause: Report<RelayRefusal>,
    ) -> Box<Self> {
        Box::new(Self { rows, cause })
    }

    /// Refuses every row of `batch` for `refusal`, answering each share the batch holds as not
    /// processed, with the refusal's description as the reason.
    pub(in crate::runtime) fn refused(
        batch: &RelayRecordBatch,
        refusal: RelayRefusal,
    ) -> Box<Self> {
        let reason = refusal.to_string();
        for ack in &batch.acks {
            ack.no_ack(reason.clone());
        }
        Self::new(batch.clone(), Report::new(refusal))
    }

    /// This refusal with rows that keep no branch alive, for a dispatch that goes on with the batch
    /// after it was refused.
    pub(in crate::runtime) fn uncounted(mut self: Box<Self>) -> Box<Self> {
        self.rows.leave_to_sessions();
        self
    }

    /// Refuses every row of `batch` for `refusal` when no consumer was left to take `prepared`, the
    /// copy made for them, answering each share that copy holds as [`Self::refused`] does.
    pub(in crate::runtime) fn returned(
        batch: &RelayRecordBatch,
        prepared: &RelayRecordBatch,
        refusal: RelayRefusal,
    ) -> Box<Self> {
        let reason = refusal.to_string();
        for ack in &prepared.acks {
            ack.no_ack(reason.clone());
        }
        Self::new(batch.clone(), Report::new(refusal))
    }

    /// Refuses `rows` for `refusal`, since their delivery to another node failed with `failure`,
    /// and answers each share they hold as not processed, with the failure as the reason.
    pub(super) fn undelivered(
        rows: RelayRecordBatch,
        failure: Report<RemoteDispatchError>,
        refusal: RelayRefusal,
    ) -> Box<Self> {
        let reason = format!("{failure:#}");
        for ack in &rows.acks {
            ack.no_ack(reason.clone());
        }
        Self::new(rows, failure.change_context(refusal))
    }

    /// The dispatch outcome that refuses every row of `batch` for `refusal`, answering its shares
    /// as [`Self::refused`] does.
    pub(in crate::runtime) fn refuse(
        batch: &RelayRecordBatch,
        refusal: RelayRefusal,
    ) -> RelayDispatchResult {
        Err(Self::refused(batch, refusal))
    }

    /// Answers the dispatcher's shares of the rows the relay took before it refused the rest, and
    /// returns its shares of the refused rows, which the dispatcher answers as it reports the
    /// refusal. `dispatched` are its shares of the whole batch. Whoever took the first rows holds
    /// shares of its own, so the dispatcher's say nothing more about them.
    pub(in crate::runtime) fn release_taken<'a>(&self, dispatched: &'a [AckSet]) -> &'a [AckSet] {
        let taken = dispatched
            .len()
            .checked_sub(self.rows.acks.len())
            .assured("a relay refuses the whole batch or the suffix it left");
        let (taken, refused) = dispatched.split_at(taken);
        for ack in taken {
            ack.ack_success();
        }
        refused
    }
}
