//! Read-only verification of an entity the operator provisions in an external system.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** How an absent entity, refused access, incompatible setup or interrupted lookup reads
//!   to an operator and maps to a connector outcome.
//! - **Depends on.** The connector outcome vocabulary.
//! - **Must not know.** Drivers, retry policy or graph state.

use std::{future::Future, pin::Pin};

use error_stack::{AttachmentKind, FrameKind, Report};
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
        reason = "the lookup distinguishes a confirmed absence and a refused access from a \
                  retryable outage"
    )
)]
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum EntityVerificationError {
    #[error(transparent)]
    Missing(#[from] MissingExternalEntity),
    /// The external system refused the client access to the entity, so the lookup says nothing about
    /// whether it exists. Keep the refusal beneath it.
    #[error("access to {kind} '{name}' was refused")]
    Refused { kind: &'static str, name: String },
    /// The lookup found the entity, but its current setup cannot accept this connector's work.
    /// Keep the incompatible detail beneath it.
    #[error("{kind} '{name}' cannot be used as configured")]
    Incompatible { kind: &'static str, name: String },
    /// The lookup could not decide whether the entity exists. Keep the transport cause beneath it.
    #[error("could not verify {kind} '{name}'")]
    Unavailable { kind: &'static str, name: String },
}

impl EntityVerificationError {
    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::Missing(_) | Self::Refused { .. } | Self::Incompatible { .. } => {
                ConnectorOutcome::Misconfiguration
            }
            Self::Unavailable { .. } => ConnectorOutcome::Transient,
        }
    }

    /// How the verification `report` keeps reads to an operator, and nothing for a report that keeps
    /// none. A missing entity is named alone, because its name is what the operator provisions. A
    /// refused, incompatible or undecided lookup is followed by the causes beneath it, which say
    /// what refused, ruled out or interrupted it. One that keeps no cause beneath it is followed
    /// instead by the description its owner attached to it, the one attached first where there are
    /// several: a driver failure with no typed cause of its own, such as a TLS handshake, says what
    /// happened only there.
    pub fn description<C>(report: &Report<C>) -> Option<String> {
        // The printable attachments a context keeps come just before it, the earliest last.
        let mut attached: Option<String> = None;
        let mut description: Option<String> = None;
        let mut caused = false;
        for frame in report.frames() {
            match &mut description {
                None => match frame.kind() {
                    FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
                        attached = Some(attachment.to_string());
                    }
                    FrameKind::Attachment(_) => {}
                    FrameKind::Context(_) => {
                        let Some(verification) = frame.downcast_ref::<Self>() else {
                            // What was attached so far describes this other context.
                            attached = None;
                            continue;
                        };
                        let text = verification.to_string();
                        match verification {
                            Self::Missing(_) => return Some(text),
                            Self::Refused { .. }
                            | Self::Incompatible { .. }
                            | Self::Unavailable { .. } => {
                                description = Some(text);
                            }
                        }
                    }
                },
                Some(text) => {
                    let FrameKind::Context(cause) = frame.kind() else {
                        continue;
                    };
                    caused = true;
                    let cause = cause.to_string();
                    // A driver's error can print its own cause, which is the next frame here.
                    if !text.ends_with(&cause) {
                        text.push_str(": ");
                        text.push_str(&cause);
                    }
                }
            }
        }
        let mut description = description?;
        if !caused && let Some(attached) = attached {
            description.push_str(": ");
            description.push_str(&attached);
        }
        Some(description)
    }
}

pub type EntityVerificationResult = error_stack::Result<(), EntityVerificationError>;

/// A bounded, read-only check using the connector's retained transport.
pub type EntityVerification<'a> =
    Pin<Box<dyn Future<Output = EntityVerificationResult> + Send + 'a>>;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[derive(Debug, Error)]
    #[error("the lookup failed")]
    struct LookupFailed;

    #[derive(Debug, Error)]
    #[error("user 'guest' may not read it")]
    struct AccessDenied;

    fn missing() -> EntityVerificationError {
        EntityVerificationError::Missing(MissingExternalEntity {
            kind: "queue",
            name: "orders".to_string(),
        })
    }

    fn refused() -> EntityVerificationError {
        EntityVerificationError::Refused {
            kind: "queue",
            name: "orders".to_string(),
        }
    }

    fn unavailable() -> EntityVerificationError {
        EntityVerificationError::Unavailable {
            kind: "queue",
            name: "orders".to_string(),
        }
    }

    fn incompatible() -> EntityVerificationError {
        EntityVerificationError::Incompatible {
            kind: "table",
            name: "orders".to_string(),
        }
    }

    #[test]
    fn only_an_interrupted_lookup_is_retried_on_the_ordinary_schedule() {
        for (verification, outcome) in [
            (missing(), ConnectorOutcome::Misconfiguration),
            (refused(), ConnectorOutcome::Misconfiguration),
            (incompatible(), ConnectorOutcome::Misconfiguration),
            (unavailable(), ConnectorOutcome::Transient),
        ] {
            assert_eq!(verification.outcome(), outcome, "{verification}");
        }
    }

    /// The description follows the verification wherever its owners put it, and names the causes
    /// beneath it where they say more than the verification does.
    #[test]
    fn a_missing_entity_is_described_alone_and_another_verification_with_its_causes() {
        let beneath = |verification: EntityVerificationError| {
            Report::new(AccessDenied)
                .attach_printable("an attachment is no cause")
                .change_context(LookupFailed)
                .change_context(verification)
                .attach_printable("nor is an attachment of the verification")
                .change_context(LookupFailed)
        };
        for (verification, described) in [
            (missing(), "queue 'orders' does not exist"),
            (
                refused(),
                "access to queue 'orders' was refused: the lookup failed: user 'guest' may not \
                 read it",
            ),
            (
                unavailable(),
                "could not verify queue 'orders': the lookup failed: user 'guest' may not read it",
            ),
            (
                incompatible(),
                "table 'orders' cannot be used as configured: the lookup failed: user 'guest' may \
                 not read it",
            ),
        ] {
            let report = beneath(verification);
            assert_eq!(
                EntityVerificationError::description(&report).as_deref(),
                Some(described)
            );
        }

        for (verification, described) in [
            (missing(), "queue 'orders' does not exist"),
            (refused(), "access to queue 'orders' was refused"),
            (
                incompatible(),
                "table 'orders' cannot be used as configured",
            ),
            (unavailable(), "could not verify queue 'orders'"),
        ] {
            let report = Report::new(verification);
            assert_eq!(
                EntityVerificationError::description(&report).as_deref(),
                Some(described)
            );
        }
        assert_eq!(
            EntityVerificationError::description(&Report::new(LookupFailed)),
            None
        );
    }

    /// What a driver fails with, printing the cause it also declares.
    #[derive(Debug, Error)]
    #[error("driver failure: {cause}")]
    struct DriverFailure {
        #[source]
        cause: AccessDenied,
    }

    #[test]
    fn a_cause_a_drivers_error_already_printed_is_not_repeated() {
        let report = Report::new(DriverFailure {
            cause: AccessDenied,
        })
        .change_context(unavailable());
        assert_eq!(
            EntityVerificationError::description(&report).as_deref(),
            Some("could not verify queue 'orders': driver failure: user 'guest' may not read it")
        );
    }

    /// A verification that keeps no cause beneath it reads with what its owner attached to it, the
    /// earliest attachment where it has several, and never with what an outer context keeps.
    #[test]
    fn a_verification_without_a_cause_reads_with_the_description_attached_to_it() {
        for (verification, described) in [
            (missing(), "queue 'orders' does not exist"),
            (
                refused(),
                "access to queue 'orders' was refused: the connection failed: the certificate \
                 names another host",
            ),
            (
                unavailable(),
                "could not verify queue 'orders': the connection failed: the certificate names \
                 another host",
            ),
            (
                incompatible(),
                "table 'orders' cannot be used as configured: the connection failed: the \
                 certificate names another host",
            ),
        ] {
            let report = Report::new(verification)
                .attach_printable("the connection failed: the certificate names another host")
                .attach_printable("a later attachment of the verification")
                .change_context(LookupFailed)
                .attach_printable("an attachment of an outer context");
            assert_eq!(
                EntityVerificationError::description(&report).as_deref(),
                Some(described)
            );
        }
        let outer = Report::new(unavailable())
            .change_context(LookupFailed)
            .attach_printable("an attachment of an outer context");
        assert_eq!(
            EntityVerificationError::description(&outer).as_deref(),
            Some("could not verify queue 'orders'")
        );
    }
}
