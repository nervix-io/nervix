//! Parsed acknowledgement and retry settings shared by validation and ingestor planning.
//!
//! Layer: decisions.
//! - **Owns.** Validating and lowering a written transport acknowledgement into its typed policy.
//! - **Depends on.** Ingestor delivery declarations, the shared retry policy and registry errors.
//! - **Must not know.** Connectors, host tasks or how a duration is scheduled at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "checks the transport's declared delivery policy")
)]

use std::{num::NonZeroU64, time::Duration};

use error_stack::{Report, ResultExt as _};
use nervix_connector::ParsedRetryPolicy;
use nervix_models::{
    ClientDeadline, DomainName, IngestAcknowledgement, IngestorName, ModelKind, ModelName, NodeRef,
    RetryPolicy, parse_duration_text,
};

use super::{
    entrypoint_plan::EntrypointPlanError,
    error::{ConnectorDeclarationIssue, ConnectorDurationSetting, RegistryError},
};

/// An acknowledging broker ingestor. The maximum keeps the width its transport declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BrokerAcknowledgement<Maximum = NonZeroU64> {
    Sequential {
        timeout: Duration,
        retry: ParsedRetryPolicy,
    },
    Parallel {
        max: Maximum,
        batch_timeout: Duration,
        timeout: Duration,
        retry: ParsedRetryPolicy,
    },
}

/// The transport declaration being validated or planned. Names are copied only on failure.
pub(super) struct IngestorDelivery<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) name: &'a IngestorName,
}

enum CheckedDelivery<Maximum> {
    Unacknowledged,
    Request,
    Broker(BrokerAcknowledgement<Maximum>),
}

impl IngestorDelivery<'_> {
    pub(super) fn validate(
        &self,
        acknowledgement: IngestAcknowledgement<'_>,
    ) -> error_stack::Result<(), RegistryError> {
        self.check(acknowledgement)?;
        Ok(())
    }

    pub(super) fn broker<Maximum>(
        &self,
        acknowledgement: IngestAcknowledgement<'_, Maximum>,
    ) -> error_stack::Result<Option<BrokerAcknowledgement<Maximum>>, EntrypointPlanError> {
        match self
            .check(acknowledgement)
            .change_context_lazy(|| self.invalid_plan())?
        {
            CheckedDelivery::Unacknowledged => Ok(None),
            CheckedDelivery::Broker(policy) => Ok(Some(policy)),
            CheckedDelivery::Request => Err(Report::new(self.invalid_plan())),
        }
    }

    pub(super) fn confirmed<Maximum>(
        &self,
        acknowledgement: IngestAcknowledgement<'_, Maximum>,
    ) -> error_stack::Result<BrokerAcknowledgement<Maximum>, EntrypointPlanError> {
        self.broker(acknowledgement)?
            .ok_or_else(|| Report::new(self.invalid_plan()))
    }

    fn invalid_plan(&self) -> EntrypointPlanError {
        EntrypointPlanError::InvalidTransportDelivery {
            ingestor: self.name.clone(),
        }
    }

    fn check<Maximum>(
        &self,
        acknowledgement: IngestAcknowledgement<'_, Maximum>,
    ) -> error_stack::Result<CheckedDelivery<Maximum>, RegistryError> {
        use ConnectorDurationSetting::{AckTimeout, BatchTimeout};

        let policy = match acknowledgement {
            IngestAcknowledgement::Unacknowledged => return Ok(CheckedDelivery::Unacknowledged),
            IngestAcknowledgement::Request { timeout, .. } => {
                self.duration(AckTimeout, timeout)?;
                return Ok(CheckedDelivery::Request);
            }
            IngestAcknowledgement::Sequential { timeout, retry } => {
                BrokerAcknowledgement::Sequential {
                    timeout: self.duration(AckTimeout, timeout)?,
                    retry: self.retry(retry)?,
                }
            }
            IngestAcknowledgement::Parallel {
                max,
                batch_timeout,
                timeout,
                retry,
            } => BrokerAcknowledgement::Parallel {
                max,
                batch_timeout: self.duration(BatchTimeout, batch_timeout)?,
                timeout: self.duration(AckTimeout, timeout)?,
                retry: self.retry(retry)?,
            },
        };
        Ok(CheckedDelivery::Broker(policy))
    }

    fn issue(&self, issue: ConnectorDeclarationIssue) -> RegistryError {
        RegistryError::InvalidConnectorDeclaration {
            domain: self.domain.clone(),
            node: NodeRef::new(ModelKind::Ingestor, ModelName::from(self.name)),
            issue,
        }
    }

    fn duration(
        &self,
        setting: ConnectorDurationSetting,
        value: &str,
    ) -> error_stack::Result<Duration, RegistryError> {
        setting.read(value, |issue| self.issue(issue))
    }

    fn retry(&self, policy: &RetryPolicy) -> error_stack::Result<ParsedRetryPolicy, RegistryError> {
        let backoff = self.duration(ConnectorDurationSetting::RetryBackoff, &policy.backoff)?;
        let max_backoff =
            self.duration(ConnectorDurationSetting::RetryMaximum, &policy.max_backoff)?;
        if max_backoff < backoff {
            return Err(Report::new(
                self.issue(ConnectorDeclarationIssue::InvertedRetry),
            ));
        }
        Ok(ParsedRetryPolicy {
            backoff,
            max_backoff,
        })
    }
}

impl ConnectorDurationSetting {
    /// Reads a checked duration without a clock. The bound fits every connector timer.
    fn read(
        self,
        value: &str,
        invalid: impl Fn(ConnectorDeclarationIssue) -> RegistryError,
    ) -> error_stack::Result<Duration, RegistryError> {
        let duration = parse_duration_text(value).change_context_lazy(|| {
            invalid(ConnectorDeclarationIssue::InvalidDuration {
                setting: self,
                value: value.to_string(),
            })
        })?;
        if duration.is_zero() && self != Self::BatchTimeout {
            return Err(Report::new(invalid(
                ConnectorDeclarationIssue::ZeroDuration { setting: self },
            )));
        }
        if duration > ClientDeadline::LONGEST {
            return Err(Report::new(invalid(
                ConnectorDeclarationIssue::UnschedulableDuration { setting: self },
            )));
        }
        Ok(duration)
    }

    pub(in crate::registry) fn parse(
        self,
        value: &str,
        domain: &DomainName,
        node: &NodeRef,
    ) -> error_stack::Result<Duration, RegistryError> {
        self.read(value, |issue| RegistryError::InvalidConnectorDeclaration {
            domain: domain.clone(),
            node: node.clone(),
            issue,
        })
    }
}
