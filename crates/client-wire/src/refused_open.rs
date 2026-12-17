//! Refused opens: what a client waits for before it sends a refused producer, consumer or
//! subscription open again, and the server's announcement that such an open can be sent again.
//!
//! A refused open is named by the request identity of the open the server refused, which a
//! session never reuses, so an announcement can never reach another open of the same session.

use error_stack::Report;

use crate::{
    codec::{Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    common::RequestId,
    frame::{EncodedFrame, ServerFrame},
    limits::SessionLimits,
    server::finish_server_message,
    wire,
};

/// What a client waits for before it sends a refused producer, consumer or subscription open
/// again. Every refusal carries one. A refusal that opening again cannot cure, such as
/// `DomainNotFound`, carries [`RefusalRecovery::Retry`], and the client treats it as its refusal
/// says: a terminal refusal is never retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefusalRecovery {
    /// The session registered this refused open and sends [`RefusedOpenAvailable`] naming its
    /// request once the cause of the refusal has passed. The client sends the open again when it
    /// arrives.
    Announced,
    /// Nothing announces that the cause of this refusal has passed. A client that retries the open
    /// does so at its own declared pace.
    Retry,
}

wire_enum!(ALL_REFUSAL_RECOVERIES: RefusalRecovery => wire::RefusalRecovery {
    Announced,
    Retry,
});

/// Which open a [`RefusedOpenAvailable`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefusedOpenKind {
    /// An [`OpenIngestorRequest`](crate::OpenIngestorRequest).
    Producer,
    /// An [`OpenEmitterRequest`](crate::OpenEmitterRequest).
    Consumer,
    /// A [`SubscribeRequest`](crate::SubscribeRequest).
    Subscription,
}

wire_enum!(ALL_REFUSED_OPEN_KINDS: RefusedOpenKind => wire::RefusedOpenKind {
    Producer,
    Consumer,
    Subscription,
});

/// An open this session was refused with [`RefusalRecovery::Announced`] can be sent again: the
/// cause of the refusal has passed. It means ask again, nothing more; the open may be refused
/// again. It travels on the session's ordered control lane, after the refusal it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RefusedOpenAvailable {
    pub kind: RefusedOpenKind,
    /// The request the server refused.
    pub request_id: RequestId,
}

impl RefusedOpenAvailable {
    pub fn encode(
        &self,
        limits: &SessionLimits,
    ) -> Result<EncodedFrame<ServerFrame>, Report<WireEncodeError>> {
        let mut encoder = Encoder::new(limits.frame_bytes(), limits);
        let available = wire::RefusedOpenAvailable::create(
            encoder.fbb(),
            &wire::RefusedOpenAvailableArgs {
                kind: Some(self.kind.into()),
                request_id: self.request_id.wire(),
            },
        );
        finish_server_message(
            encoder,
            EncodedUnion::new(wire::ServerBody::RefusedOpenAvailable, available),
        )
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        available: wire::RefusedOpenAvailable<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        Ok(Self {
            kind: decoder.required_enumeration("RefusedOpenAvailable.kind", available.kind())?,
            request_id: RequestId::decode(
                decoder,
                "RefusedOpenAvailable.request_id",
                available.request_id(),
            )?,
        })
    }
}
