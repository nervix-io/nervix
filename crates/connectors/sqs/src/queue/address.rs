//! The URL one SQS ingestor or emitter instance addresses its queue by, and the lookup that
//! resolves it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Whether an instance knows the URL of its queue, the `GetQueueUrl` lookup that
//!   resolves it and is the instance's verification of the queue the operator provisioned, and the
//!   URL a queue the service stopped answering for keeps for the messages already received through
//!   it.
//! - **Depends on.** The SQS client both directions build, the typed answers of the queue service
//!   and the connector contract's verification outcomes.
//! - **Must not know.** Messages, records, batches, or the host's retry policy.
//!
//! # The lookup is the verification
//!
//! Every request an instance sends addresses its queue by the URL the service resolves the queue's
//! name to. That lookup is the read-only check the host runs once the instance has resumed and
//! before it marks it ready: a queue the service does not have is missing, a lookup the service
//! refuses with an answer the entity declares a misconfiguration is refused, and any other failure
//! leaves whether the queue exists undecided. Nervix never creates the queue.
//!
//! A resolved URL serves every later request until the service answers one with a queue it does
//! not have. The address is then stale: the instance looks the queue up again before it sends
//! anything more, and settles the messages it already received through the URL they arrived on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]

use error_stack::Report;
use nervix_connector::{EntityVerificationError, EntityVerificationResult, MissingExternalEntity};
use nervix_models::{ConnectorKind, ExternalOutcomeDeclaration};
use thiserror::Error;

use crate::queue::connection::{SqsRequest, SqsServiceClient};

/// What a verification of an SQS queue names the entity it looked for.
pub(crate) const SQS_QUEUE: &str = "SQS queue";

/// The service answered a lookup without the URL the queue is addressed by.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{connector} queue '{queue}' has no URL", connector = ConnectorKind::Sqs)]
pub(crate) struct MissingSqsQueueUrl {
    queue: String,
}

/// Where one instance stands with the URL of its queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QueueAddress {
    /// No lookup has resolved the queue yet.
    Unresolved,
    /// A lookup resolved the queue to this URL, which every request addresses.
    Resolved(String),
    /// The service answered a request to this URL with a queue it does not have. The messages
    /// received through it still settle through it, and the next resume looks the queue up again.
    Stale(String),
}

impl QueueAddress {
    /// Whether the instance looks its queue up before it sends another request.
    pub(crate) fn needs_lookup(&self) -> bool {
        match self {
            Self::Resolved(_) => false,
            Self::Unresolved | Self::Stale(_) => true,
        }
    }

    /// The URL a new request addresses, absent until a lookup resolved it and once an answer made
    /// it stale.
    pub(crate) fn resolved(&self) -> Option<&str> {
        match self {
            Self::Resolved(url) => Some(url),
            Self::Unresolved | Self::Stale(_) => None,
        }
    }

    /// The URL the messages already received settle through, the one they arrived on, absent
    /// before any lookup resolved one.
    pub(crate) fn received_through(&self) -> Option<&str> {
        match self {
            Self::Resolved(url) | Self::Stale(url) => Some(url),
            Self::Unresolved => None,
        }
    }

    /// Records that the service answered a request to the resolved URL with a queue it does not
    /// have, so the instance looks the queue up again before its next request.
    pub(crate) fn mark_stale(&mut self) {
        if let Self::Resolved(url) = self {
            let url = std::mem::take(url);
            *self = Self::Stale(url);
        }
    }

    /// Looks `queue` up through `client` and resolves this address to the URL the service answers
    /// with. `declared`, the outcomes of the entity that looks it up, decides whether a refusal of
    /// the lookup is a misconfiguration.
    pub(crate) async fn look_up(
        &mut self,
        client: &SqsServiceClient,
        queue: &str,
        declared: &[ExternalOutcomeDeclaration],
    ) -> EntityVerificationResult {
        let answered = client.sdk().get_queue_url().queue_name(queue).send().await;
        let response = match answered {
            Ok(response) => response,
            Err(error) => {
                let failure = client.failed(SqsRequest::QueueLookup, &error);
                let entity = MissingExternalEntity {
                    kind: SQS_QUEUE,
                    name: queue.to_owned(),
                };
                let verification = match failure.answer() {
                    Some(answer) => answer.verification(entity, declared),
                    None => EntityVerificationError::Unavailable {
                        kind: SQS_QUEUE,
                        name: queue.to_owned(),
                    },
                };
                return Err(failure.report(verification));
            }
        };
        let Some(url) = response.queue_url() else {
            return Err(Report::new(MissingSqsQueueUrl {
                queue: queue.to_owned(),
            })
            .change_context(EntityVerificationError::Unavailable {
                kind: SQS_QUEUE,
                name: queue.to_owned(),
            }));
        };
        *self = Self::Resolved(url.to_owned());
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "address_tests.rs"]
mod tests;
