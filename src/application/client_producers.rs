//! Attaching application producers to the node that executes their client ingestor.
//!
//! Layer: edges.
//!
//! - **Owns.** Attaching a producer to a client ingestor this node executes, or through the one
//!   ordered link this node keeps to each other node to a client ingestor that node executes; one
//!   handle a session submits, closes and detaches through wherever the ingestor runs; and the
//!   events a forwarded producer receives, which mirror those of a local one.
//! - **Depends on.** The runtime's client ingestor endpoints, the interconnect's ordered duplex
//!   streams, and the client producer vocabulary.
//! - **Must not know.** Sessions, the session wire, Plexus, or how a batch is decoded or admitted.
//!
//! A local producer is attached to this node's endpoint directly. A forwarded one is attached by
//! the owning node on behalf of this one, which grants no batch larger than one frame of the link
//! carries within both nodes' relay bounds. Attaching reserves no memory on either node: each
//! batch's credit is held in this node's memory, and for a forwarded producer in the owning node's
//! too, before its client may send the batch. Either way the session sees the same handle and
//! the same events: one outcome per batch, admission changes, and at most one end, after which the
//! events close. Losing a link ends every producer forwarded over it with `OwnerLost`, after its
//! batches the owning node cannot have admitted are answered as not admitted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

mod link;

use std::num::NonZeroU64;

use bytes::Bytes;
use nervix_interconnect::{HandlerRegistrationError, Transport};
use nervix_models::{
    ClientProducerDescription, ClientProducerLimits, ClientProducerRefusal, ClusterNodeName,
    DomainName, IngestorName, SchemaField, UserName,
};

use self::link::{ClientProducerLinkItem, ForwardedProducer, ProducerLinks};
pub(in crate::application) use self::link::{OwnerShare, OwnerShares};
use super::{client_endpoint_availability::LinkSince, client_link_bounds::ClientLinkBounds};
use crate::runtime::{
    ClientProducerEvents, ClientProducerHandle, ClientProducerOpenRequest, ClientProducerRetention,
    ClientSubmissionId, OpenedClientProducer, Runtime,
};

/// The largest batch one forwarded `Submit` frame carries within a frame bound of `frame_bytes`,
/// or `None` when the bound cannot hold the frame's envelope and a byte of batch beside it.
pub(in crate::application) fn largest_forwarded_batch_within(
    frame_bytes: u64,
) -> Option<NonZeroU64> {
    ClientProducerLinkItem::largest_batch_within(frame_bytes)
}

/// The smallest frame bound that carries a forwarded batch: a `Submit` frame's envelope and one
/// byte of batch beside it.
pub(in crate::application) fn smallest_forwarded_batch_frame() -> NonZeroU64 {
    ClientProducerLinkItem::smallest_submit_frame()
}

/// What a session asks for when it opens a producer.
pub(in crate::application) struct ProducerOpen {
    /// The identity authenticated by the session that opens this producer.
    pub(in crate::application) user: UserName,
    pub(in crate::application) domain: DomainName,
    pub(in crate::application) ingestor: IngestorName,
    pub(in crate::application) expected_fields: Vec<SchemaField>,
    pub(in crate::application) limits: ClientProducerLimits,
    /// The largest batch one submission frame of the session carries. A forwarded producer's link
    /// lowers it to what one of its own frames carries where that is less.
    pub(in crate::application) max_batch_bytes: NonZeroU64,
}

/// An attached producer: what its open established, the route its batches take, and the events
/// that answer it.
pub(in crate::application) struct OpenedRoute {
    pub(in crate::application) description: ClientProducerDescription,
    pub(in crate::application) route: ProducerRoute,
    pub(in crate::application) events: ClientProducerEvents,
}

/// Where one producer's batches go. Dropping it detaches the producer without answering what it
/// still has outstanding.
pub(in crate::application) enum ProducerRoute {
    /// To this node's endpoint.
    Local(ClientProducerHandle),
    /// Over the link to the node that executes the ingestor.
    Forwarded(ForwardedProducer),
}

/// Why a producer was not attached to the client ingestor of the node that executes it.
pub(in crate::application) enum ProducerOpenFailure {
    /// The node that executes the ingestor refused it; this node's own runtime when it is that
    /// node.
    Refused(ClientProducerRefusal),
    /// The link to the node that executes the ingestor ended before that node answered.
    LinkEnded(LinkSince),
    /// The node that executes the ingestor did not answer within the open's deadline, over a link
    /// that did not end.
    Unanswered,
}

/// A route that took no batch: the link to the node that executes the ingestor already ended, so
/// the batch never left this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) struct RouteEnded;

/// Where a producer's credit needs memory besides this node's own share.
#[derive(Clone)]
pub(in crate::application) enum CreditRoute {
    /// The ingestor runs on this node, so this node's own share covers each batch.
    Local,
    /// The ingestor runs on another node, which holds its own share of each credit.
    Forwarded(OwnerShares),
}

impl ProducerRoute {
    /// Hands one batch to the endpoint under the credit it uses. The endpoint answers it with
    /// exactly one outcome once it took the batch.
    pub(in crate::application) fn submit(
        &self,
        submission: ClientSubmissionId,
        credit: NonZeroU64,
        batch: Bytes,
    ) -> Result<(), RouteEnded> {
        match self {
            Self::Local(handle) => {
                handle.submit(submission, batch);
                Ok(())
            }
            Self::Forwarded(forwarded) => forwarded.submit(submission, credit, batch),
        }
    }

    /// Where this producer's credits need memory besides this node's own share.
    pub(in crate::application) fn credit_route(&self) -> CreditRoute {
        match self {
            Self::Local(_) => CreditRoute::Local,
            Self::Forwarded(forwarded) => CreditRoute::Forwarded(forwarded.shares()),
        }
    }

    /// Stops admission. The events close once every batch has its outcome.
    pub(in crate::application) fn close(self) {
        match self {
            Self::Local(handle) => handle.close(),
            Self::Forwarded(forwarded) => forwarded.close(),
        }
    }
}

/// This node's producer attachments to client ingestors, local and forwarded. Cloning it shares
/// the links.
#[derive(Clone)]
pub(in crate::application) struct ClientProducerRouter {
    runtime: Runtime,
    local_node: ClusterNodeName,
    links: ProducerLinks,
    settings: nervix_models::ClientLinkCapabilities,
    /// The largest batch this node grants a producer another node forwards to it.
    largest_received_batch: NonZeroU64,
}

impl ClientProducerRouter {
    /// The router of a node whose link frames carry what `bounds` says within its relay bounds.
    pub(in crate::application) fn new(
        runtime: Runtime,
        interconnect: Transport,
        local_node: ClusterNodeName,
        settings: nervix_models::ClientLinkCapabilities,
        bounds: ClientLinkBounds,
    ) -> Self {
        // The transport encodes a link's frames with this node's executor, within its relay
        // encoded limit.
        let links = ProducerLinks::new(
            interconnect,
            local_node.clone(),
            settings,
            bounds.largest_sent_batch(),
        );
        Self {
            runtime,
            local_node,
            links,
            settings,
            largest_received_batch: bounds.largest_received_batch(),
        }
    }

    /// Serves the links other nodes open to attach producers to the client ingestors this node
    /// executes.
    pub(in crate::application) fn serve_links(
        &self,
        interconnect: &Transport,
    ) -> error_stack::Result<(), HandlerRegistrationError> {
        link::serve_owner_links(
            interconnect,
            self.runtime.clone(),
            self.settings,
            self.largest_received_batch,
        )
    }

    /// Attaches a producer to the client ingestor `owner` executes.
    pub(in crate::application) async fn open(
        &self,
        owner: &ClusterNodeName,
        open: ProducerOpen,
    ) -> Result<OpenedRoute, ProducerOpenFailure> {
        if *owner != self.local_node {
            return self.links.open(owner, open).await;
        }
        let ProducerOpen {
            user,
            domain,
            ingestor,
            expected_fields,
            limits,
            max_batch_bytes,
        } = open;
        let request = ClientProducerOpenRequest {
            user,
            domain,
            ingestor,
            expected_fields,
            limits,
            max_batch_bytes,
            retention: ClientProducerRetention::Local,
        };
        let OpenedClientProducer {
            description,
            handle,
            events,
        } = self
            .runtime
            .open_client_producer(request)
            .await
            .map_err(ProducerOpenFailure::Refused)?;
        Ok(OpenedRoute {
            description,
            route: ProducerRoute::Local(handle),
            events,
        })
    }
}
