//! The scenario-held failure of one ingestor: an intake its task rechecks, or a peer that refuses
//! every resume.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Holding an ingestor failed, clearing it, the recheck cadence its task reads, and what
//!   the test peer answers a resume it refuses.
//! - **Depends on.** Vocabulary ingestor identities and the shared test injector.
//! - **Must not know.** Connector drivers, intake decisions, placement or metric storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scenario-held ingestor failure seam")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "the harness owns ingestor failure control and observations"
    )
)]

use std::time::Duration;

use error_stack::Report;
use nervix_connector::IngestorError;
use nervix_models::{IngestorEntityKind, IngestorName};

use super::FaultInjection;

#[derive(Clone, Copy, Debug)]
pub(super) enum IngestorFault {
    Intake(Duration),
    Resume(IngestorResumeFault),
}

/// What the test peer answers every resume of the ingestor it refuses.
#[derive(Clone, Copy, Debug, thiserror::Error)]
pub(crate) enum IngestorResumeFault {
    #[error("the test peer refused the ingestor's credentials")]
    CredentialsRefused,
    #[error("the test peer refused the ingestor's connection")]
    ConnectionRefused,
}

impl IngestorResumeFault {
    /// The failure a resume of an ingestor of `kind` meets: an operator repairs refused
    /// credentials, and a refused connection may be accepted at the next attempt.
    pub(crate) fn report(self, kind: IngestorEntityKind) -> Report<IngestorError> {
        let connector = kind.connector().keyword();
        let context = match self {
            Self::CredentialsRefused => IngestorError::Misconfigured { connector },
            Self::ConnectionRefused => IngestorError::Resume { connector },
        };
        Report::new(self).change_context(context)
    }
}

impl FaultInjection {
    /// Holds `ingestor` failed until [`Self::clear_ingestor_fault`]. Its task reports the failed
    /// intake with `recheck` as its retry backoff and checks every `recheck` whether it may run
    /// again.
    pub fn fail_ingestor(&self, ingestor: &str, recheck: Duration) {
        self.inner.failed_ingestors.insert(
            ingestor.to_ascii_lowercase(),
            IngestorFault::Intake(recheck),
        );
    }

    /// Refuses the ingestor's credentials at every resume until the scenario clears the fault.
    pub fn refuse_ingestor_credentials(&self, ingestor: &str) {
        self.inner.failed_ingestors.insert(
            ingestor.to_ascii_lowercase(),
            IngestorFault::Resume(IngestorResumeFault::CredentialsRefused),
        );
    }

    /// Refuses the ingestor's connection at every resume until the scenario clears the fault.
    pub fn refuse_ingestor_connection(&self, ingestor: &str) {
        self.inner.failed_ingestors.insert(
            ingestor.to_ascii_lowercase(),
            IngestorFault::Resume(IngestorResumeFault::ConnectionRefused),
        );
    }

    pub fn clear_ingestor_fault(&self, ingestor: &str) {
        self.inner
            .failed_ingestors
            .remove(&ingestor.to_ascii_lowercase());
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario selects one retained ingestor failure seam",
            key = "one test ingestor",
            bound = "one keyed presence read with no retained guard"
        )
    )]
    pub(crate) fn ingestor_is_failed(&self, ingestor: &IngestorName) -> bool {
        matches!(
            self.ingestor_fault(ingestor),
            Some(IngestorFault::Intake(_))
        )
    }

    /// How often `ingestor` rechecks whether it may run again while the scenario holds it failed,
    /// absent while it is not failed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the scenario selects one retained ingestor failure seam",
            key = "one test ingestor",
            bound = "one keyed read of a copied recheck cadence with no retained guard"
        )
    )]
    pub(crate) fn failed_ingestor_recheck(&self, ingestor: &IngestorName) -> Option<Duration> {
        match self.ingestor_fault(ingestor) {
            Some(IngestorFault::Intake(recheck)) => Some(recheck),
            _ => None,
        }
    }

    /// What the test peer answers the next resume of `ingestor`, absent while the scenario refuses
    /// it nothing.
    pub(crate) fn ingestor_resume_fault(
        &self,
        ingestor: &IngestorName,
    ) -> Option<IngestorResumeFault> {
        match self.ingestor_fault(ingestor) {
            Some(IngestorFault::Resume(fault)) => Some(fault),
            Some(IngestorFault::Intake(_)) | None => None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the harness selects the ingestor's retained fault",
            key = "one test ingestor",
            bound = "one keyed read with no retained guard"
        )
    )]
    fn ingestor_fault(&self, ingestor: &IngestorName) -> Option<IngestorFault> {
        self.inner
            .failed_ingestors
            .get(&ingestor.as_str().to_ascii_lowercase())
            .as_deref()
            .copied()
    }
}
