//! When an ingestor tries its transport again after a failure, whatever failed.
//!
//! Layer: data plane.
//!
//! - **Owns.** The one cadence an ingestor instance waits on before its next attempt after a failed
//!   resume, read, requested reconnect, acknowledgement or rejection, and after a failed service of
//!   a transport the host holds; how the wait grows, what returns it to its start, and which wait a
//!   misconfiguration takes.
//! - **Depends on.** The retry policy an ingestor declares, or its node's reconnect policy where it
//!   declares none, the shared bounded backoff and the ingestor contract's typed failures.
//! - **Must not know.** A connector driver, how a failure is rendered or shown, or what a loop does
//!   once its wait ended.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use nervix_connector::{IngestorAckPolicy, IngestorError, ParsedRetryPolicy, RetryBackoffSettings};
use nervix_models::{ConnectorOutcome, DataPlaneSettings};

use super::super::super::{
    RuntimeReconnectBackoff,
    reconnect_backoff::{connector_retry_delay, reconnect_policy},
};

/// The one cadence an ingestor instance tries its transport again on.
///
/// The first failure waits the policy's `BACKOFF`, each further one longer, up to `MAX`, and work
/// that succeeded returns the wait to `BACKOFF`. Nothing makes a wait shorter or longer than its
/// policy says.
#[derive(Debug, Clone)]
pub(in crate::runtime::ingestors) struct IngestorRetryCadence {
    backoff: RuntimeReconnectBackoff,
}

impl IngestorRetryCadence {
    /// The policy of an ingestor whose delivery mode runs as `acknowledgement`: the one the mode
    /// declares, or this node's reconnect policy in a mode that declares none.
    pub(in crate::runtime::ingestors) fn policy(
        acknowledgement: IngestorAckPolicy,
        settings: DataPlaneSettings,
    ) -> ParsedRetryPolicy {
        match acknowledgement {
            IngestorAckPolicy::None => reconnect_policy(settings),
            IngestorAckPolicy::Sequential { retry, .. }
            | IngestorAckPolicy::Parallel { retry, .. } => retry,
        }
    }

    /// The cadence of `policy`, whose waits grow as the node's `settings` say.
    pub(in crate::runtime::ingestors) fn new(
        policy: ParsedRetryPolicy,
        settings: RetryBackoffSettings,
    ) -> Self {
        Self {
            backoff: RuntimeReconnectBackoff::from_policy(policy, settings),
        }
    }

    /// The wait the next failure takes, which this leaves as it is.
    pub(super) fn wait(&self) -> IngestorRetryWait {
        IngestorRetryWait {
            ordinary: self.backoff.next_delay(),
            maximum: self.backoff.max_delay(),
        }
    }

    /// The wait the failure at hand takes, after which the wait of the next one has grown.
    pub(super) fn take_wait(&mut self) -> IngestorRetryWait {
        let maximum = self.backoff.max_delay();
        IngestorRetryWait {
            ordinary: self.backoff.take_next_delay(),
            maximum,
        }
    }

    /// Returns the wait to the policy's `BACKOFF`, because work succeeded.
    pub(super) fn reset(&mut self) {
        self.backoff.reset();
    }
}

/// How long one wait of an [`IngestorRetryCadence`] lasts, which depends on what failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IngestorRetryWait {
    ordinary: Duration,
    maximum: Duration,
}

impl IngestorRetryWait {
    /// The wait after `error`: the policy's `MAX` after a misconfiguration, which only an operator
    /// repairs, and the grown wait after every other failure.
    pub(super) fn after(self, error: &Report<IngestorError>) -> Duration {
        let outcome = error.current_context().outcome();
        connector_retry_delay(
            outcome == ConnectorOutcome::Misconfiguration,
            self.ordinary,
            self.maximum,
        )
    }

    /// The wait after a batch the graph failed, which no failure of the transport explains.
    pub(super) fn after_failed_batch(self) -> Duration {
        self.ordinary
    }
}
