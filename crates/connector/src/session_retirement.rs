//! A broker session an ingestor instance owes a retirement, as the host keeps the debt.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The handle through which an instance learns, once as it opens, that it must retire
//!   the broker session it resumes before it subscribes, whether the host already retired it, and
//!   through which it records the retirement before it subscribes.
//! - **Depends on.** `error-stack` and shared ownership.
//! - **Must not know.** Where the host keeps or replicates the debt, which node runs an instance,
//!   or any driver.
//!
//! An alteration can leave an instance's broker session holding a subscription the replacement
//! does not declare. The host keeps that debt where every node that may run the instance reads it,
//! and hands an instance that owes it a [`SessionRetirement`]. The instance retires the session,
//! records that through the handle, and only then subscribes, so no later start retires a session
//! a subscription of the replacement may already hold.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::fmt;

use async_trait::async_trait;
use error_stack::Report;
use nervix_primitives::sync::StdArc;
use thiserror::Error;

/// Why the host did not record that an instance retired the broker session it owed. Its cause is
/// beneath; the debt stays owed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the host did not record that the instance retired its broker session")]
pub struct SessionRetirementRecordError;

/// The host's side of one instance's owed session retirement.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an instance records its owed retirement at most once per resume, before it \
                  subscribes, and never per record"
    )
)]
pub trait SessionRetirementServices: Send + Sync + 'static {
    /// Records that the instance retired the session, and returns only once every node that may
    /// run the instance next reads the debt as paid.
    async fn record_retired(&self) -> Result<(), Report<SessionRetirementRecordError>>;
}

/// The retirement one ingestor instance owes the broker session it resumes, which the host hands
/// it through `IngestorHost::session_retirement`.
#[derive(Clone)]
pub struct SessionRetirement {
    /// A trait object takes the standard reference count, because the boundary's `Arc` cannot be
    /// coerced to one.
    services: StdArc<dyn SessionRetirementServices>,
    retired_by_host: bool,
}

impl SessionRetirement {
    /// A retirement the instance owes and makes itself.
    pub fn owed(services: impl SessionRetirementServices) -> Self {
        Self {
            services: StdArc::new(services),
            retired_by_host: false,
        }
    }

    /// A retirement the host already made on the instance's node, after the preceding input
    /// stopped and before the instance opened, which the instance only records.
    pub fn retired_by_host(services: impl SessionRetirementServices) -> Self {
        Self {
            services: StdArc::new(services),
            retired_by_host: true,
        }
    }

    /// Whether the host already retired the session, so the instance only records it.
    pub fn is_retired_by_host(&self) -> bool {
        self.retired_by_host
    }

    /// Records that the instance retired the session. It returns once the record is durable and
    /// every node that may run the instance next reads it.
    pub async fn record_retired(&self) -> Result<(), Report<SessionRetirementRecordError>> {
        self.services.record_retired().await
    }
}

impl fmt::Debug for SessionRetirement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionRetirement")
            .field("retired_by_host", &self.retired_by_host)
            .finish_non_exhaustive()
    }
}
