//! Read-only verification of an entity the operator provisions in an external system.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The typed distinction between an absent entity and an interrupted lookup.
//! - **Depends on.** The connector outcome vocabulary.
//! - **Must not know.** Drivers, retry policy or graph state.

use std::{future::Future, pin::Pin};

use nervix_models::ConnectorOutcome;
use thiserror::Error;

/// The external system confirmed that this entity does not exist.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("{kind} '{name}' does not exist")]
pub struct MissingExternalEntity {
    pub kind: &'static str,
    pub name: String,
}

#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the lookup distinguishes a confirmed absence from a retryable outage"
    )
)]
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum EntityVerificationError {
    #[error(transparent)]
    Missing(#[from] MissingExternalEntity),
    /// The lookup could not decide whether the entity exists. Keep the transport cause beneath it.
    #[error("could not verify {kind} '{name}'")]
    Unavailable { kind: &'static str, name: String },
}

impl EntityVerificationError {
    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::Missing(_) => ConnectorOutcome::Misconfiguration,
            Self::Unavailable { .. } => ConnectorOutcome::Transient,
        }
    }
}

pub type EntityVerificationResult = error_stack::Result<(), EntityVerificationError>;

/// A bounded, read-only check using the connector's retained transport.
pub type EntityVerification<'a> =
    Pin<Box<dyn Future<Output = EntityVerificationResult> + Send + 'a>>;
