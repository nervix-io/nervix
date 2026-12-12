//! What a NATS server's answers mean for the work they answer.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the answers a NATS server gives a client that say its setup prevents what
//!   it asked for: its refusal of the client's login, and its notice that it refused one publish or
//!   subscription on a subject the client may not use; the outcome a NATS entity declares for
//!   each; what such an answer to a lookup says about the stream or consumer looked up; and handing
//!   a client's refusal notices to the entity that owns the client.
//! - **Depends on.** The NATS driver's connection errors, server errors and events, the connector
//!   contract's verification outcomes, the outcomes the NATS vocabulary declares and the
//!   boundary's watch channel.
//! - **Must not know.** Records, subscriptions, publishing modes, or the host's retry policy.
//!
//! # A refusal arrives apart from what it refuses
//!
//! A NATS server answers a login it refuses with `-ERR 'Authorization Violation'` before the
//! client is connected, and the client fails its connection with that kind. A logged-in client's
//! publish or subscription on a subject it may not use gets no answer of its own: the server drops
//! the message, or ignores the subscription, and sends a separate notice that names the subject.
//! The client hands that notice to its event callback, on a task of its own, after the operation
//! that caused it returned, and gives it no code: the notice's text is all a NATS entity can read,
//! so the outcomes it declares match that text. An entity therefore learns of such a refusal when
//! the notice arrives. Its client's event callback leaves each notice the entity declares a
//! misconfiguration in a [`NatsRefusals`] watch the entity holds, and the entity's next step that
//! waits on its server, or checks before it sends, ends on it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use async_nats::{ConnectError, ConnectErrorKind, Event, ServerError};
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_models::{
    ConnectorKind, ConnectorOutcome, ExternalOutcomeDeclaration, ExternalResponseCode,
    NATS_AUTHORIZATION_VIOLATION,
};
use nervix_primitives::sync::{Arc, watch};
use thiserror::Error;

/// What a NATS server answered a client with, where the answer says the client's setup prevents
/// what it asked for.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a refused login or a refused subject is the server's answer, which the entity's \
                  declared outcomes classify"
    )
)]
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum NatsAnswer {
    /// The server refused the client's login.
    #[error(
        "{connector} answered: {answer}",
        connector = ConnectorKind::Nats,
        answer = NATS_AUTHORIZATION_VIOLATION
    )]
    LoginRefused,
    /// The server's notice that it refused one publish or one subscription of the client, as the
    /// server wrote it.
    #[error("{connector} answered: {notice}", connector = ConnectorKind::Nats)]
    Refused { notice: String },
}

impl NatsAnswer {
    /// The refusal of the client's login a failed connection reports, and nothing for a
    /// connection that failed for another reason, such as an unreachable server.
    pub(crate) fn of_connection(error: &ConnectError) -> Option<Self> {
        match error.kind() {
            ConnectErrorKind::AuthorizationViolation => Some(Self::LoginRefused),
            ConnectErrorKind::ServerParse
            | ConnectErrorKind::Dns
            | ConnectErrorKind::Authentication
            | ConnectErrorKind::TimedOut
            | ConnectErrorKind::Tls
            | ConnectErrorKind::Io
            | ConnectErrorKind::MaxReconnects
            // The driver signals this terminal client fault separately from server answers.
            | ConnectErrorKind::ReceiveLimit(_) => None,
        }
    }

    /// The refusal a server notice states, where `declared` makes the notice a misconfiguration.
    /// Any other notice, such as one about a slow consumer, refuses nothing of the entity's.
    fn of_notice(error: &ServerError, declared: &[ExternalOutcomeDeclaration]) -> Option<Self> {
        let ServerError::Other(notice) = error else {
            return None;
        };
        let refused = Self::Refused {
            notice: notice.clone(),
        };
        match refused.outcome(declared) {
            ConnectorOutcome::Misconfiguration => Some(refused),
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => None,
        }
    }

    /// The answer as a NATS entity's outcomes name it: the protocol's own name for a refused
    /// login, and the notice's text for a refused subject, which carries no code.
    fn answer(&self) -> ExternalResponseCode<'_> {
        match self {
            Self::LoginRefused => ExternalResponseCode::Code(NATS_AUTHORIZATION_VIOLATION),
            Self::Refused { notice } => ExternalResponseCode::Text(notice),
        }
    }

    /// The outcome `declared` gives this answer. An answer it does not name is transient.
    pub(crate) fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> ConnectorOutcome {
        match ExternalOutcomeDeclaration::outcome_of(declared, self.answer()) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// Whether `report` keeps an answer beneath it that `declared` makes a misconfiguration.
    pub(crate) fn misconfigures<C>(
        report: &error_stack::Report<C>,
        declared: &[ExternalOutcomeDeclaration],
    ) -> bool {
        let Some(answer) = report.downcast_ref::<Self>() else {
            return false;
        };
        answer.outcome(declared) == ConnectorOutcome::Misconfiguration
    }

    /// What this answer to a lookup of `entity` says: that the server refused the client access to
    /// it, which says nothing about whether it exists.
    pub(crate) fn refused_lookup(entity: MissingExternalEntity) -> EntityVerificationError {
        let MissingExternalEntity { kind, name } = entity;
        EntityVerificationError::Refused { kind, name }
    }
}

/// The refusals a NATS client's server sent its entity: the client's event callback leaves each
/// one the entity declares a misconfiguration here, and the entity takes it from its own
/// [`NatsRefusalWatch`].
#[derive(Clone)]
pub(crate) struct NatsRefusals {
    sender: Arc<watch::Sender<Option<NatsAnswer>>>,
    declared: &'static [ExternalOutcomeDeclaration],
}

/// An entity's view of the refusals its client's server sent it, each read once.
pub(crate) struct NatsRefusalWatch {
    receiver: watch::Receiver<Option<NatsAnswer>>,
}

impl NatsRefusals {
    /// A place for the refusals an entity that declares the outcomes `declared` hears from its
    /// client's server, and the entity's view of it.
    pub(crate) fn channel(
        declared: &'static [ExternalOutcomeDeclaration],
    ) -> (Self, NatsRefusalWatch) {
        let (sender, receiver) = watch::channel(None);
        let refusals = Self {
            sender: Arc::new(sender),
            declared,
        };
        (refusals, NatsRefusalWatch { receiver })
    }

    /// Leaves the refusal `event` states, where it is a server notice the entity declares a
    /// misconfiguration. The newest refusal replaces one the entity has not read yet, since each
    /// says the same of the entity's setup.
    pub(crate) fn observe(&self, event: &Event) {
        let Event::ServerError(error) = event else {
            return;
        };
        if let Some(refusal) = NatsAnswer::of_notice(error, self.declared) {
            self.sender.send_replace(Some(refusal));
        }
    }
}

impl NatsRefusalWatch {
    /// The refusal that arrived since the entity last read one, which it reads now, also once the
    /// client that sent it is gone.
    pub(crate) fn take(&mut self) -> Option<NatsAnswer> {
        let latest = self.receiver.borrow_and_update();
        if !latest.has_changed() {
            return None;
        }
        (*latest).clone()
    }

    /// Reads every refusal that arrived so far without keeping it, where another view of these
    /// refusals already answered for it, so the entity's next step does not end on it again.
    pub(crate) fn mark_read(&mut self) {
        self.receiver.mark_unchanged();
    }

    /// Waits for the next refusal the server sends. It never resolves once the client is gone,
    /// which only the end of whatever the entity waits on beside it ends.
    pub(crate) async fn next(&mut self) -> NatsAnswer {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.receiver.changed().await.is_err() {
                return std::future::pending().await;
            }
            if let Some(refusal) = self.receiver.borrow_and_update().clone() {
                return refusal;
            }
        }
    }

    /// Another view of the same refusals, which has read what this one has: it sees a refusal this
    /// one has not read yet, and each that arrives later.
    pub(crate) fn fork(&self) -> Self {
        Self {
            receiver: self.receiver.clone(),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
