//! Enumeration of a Pulsar topic's external partition coordinates.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Bounded driver metadata lookup and its typed outcomes.
//! - **Depends on.** The shared Pulsar client builder, vocabulary coordinates and the outward
//!   TLS policy the inspector reads through its host handle.
//! - **Must not know.** Branches, schedules, placement, leadership or runtime records.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns bounded broker partition enumeration")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        tls_policy,
        reason = "the Pulsar partition inspector connects its client under its node's outward TLS \
                  policy"
    )
)]

use std::{num::NonZeroU32, time::Duration};

use error_stack::{Report, ResultExt as _};
use nervix_connector::PartitionInspectorHost;
use nervix_models::{ClientConfigEntry, ExternalPartitionSet, PulsarTopicName};
use nervix_primitives::time::timeout;
use pulsar::{OperationRetryOptions, Pulsar, TokioExecutor};
use thiserror::Error;

use super::connection::PulsarClientConnection;

#[derive(Debug, Error)]
pub enum PulsarPartitionObservationError {
    #[error("{connector} partition observer could not connect", connector = nervix_models::ConnectorKind::Pulsar)]
    Connect,
    #[error("{connector} partition metadata lookup failed", connector = nervix_models::ConnectorKind::Pulsar)]
    Lookup,
    #[error("{connector} partition observation exceeded its {budget:?} operation deadline", connector = nervix_models::ConnectorKind::Pulsar)]
    Deadline { budget: Duration },
}

pub struct PulsarTopicPartitionInspector {
    client: Pulsar<TokioExecutor>,
    topic: String,
    budget: Duration,
}

impl nervix_connector::ConnectorDeclarations for PulsarTopicPartitionInspector {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_pulsar_declarations::PulsarDeclarations::DEFINED_NAMES;
}

impl nervix_connector::PartitionInspector for PulsarTopicPartitionInspector {
    const CONNECTOR: nervix_models::ConnectorKind = nervix_models::ConnectorKind::Pulsar;
}

impl PulsarTopicPartitionInspector {
    /// Connects the inspector's client for `topic`, with its handshakes under the outward TLS
    /// policy `host` hands over.
    pub async fn connect(
        config: &[ClientConfigEntry],
        topic: &PulsarTopicName,
        host: &PartitionInspectorHost,
    ) -> Result<Self, Report<PulsarPartitionObservationError>> {
        let budget = OperationRetryOptions::default().operation_timeout;
        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "Bounds the Pulsar partition inspector's connection and handshakes"
            )
        )]
        let client = timeout(
            budget,
            // The inspector stops no instance: a broker its receive limit refuses fails only this
            // observation, and the ingestor's own client stops the ingestor.
            PulsarClientConnection::new(
                config,
                None,
                host.tls_policy(),
                nervix_connector::ClientReceiveStop::default(),
            )
            .open(),
        )
        .await
        .change_context(PulsarPartitionObservationError::Deadline { budget })?
        .change_context(PulsarPartitionObservationError::Connect)?;
        Ok(Self {
            client,
            topic: super::qualified_topic(config, topic),
            budget,
        })
    }

    pub async fn partitions(
        &self,
    ) -> Result<ExternalPartitionSet, Report<PulsarPartitionObservationError>> {
        let count = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                self.budget,
                self.client
                    .lookup_partitioned_topic_number(self.topic.clone()),
            )
        )
        .await
        .change_context(PulsarPartitionObservationError::Deadline {
            budget: self.budget,
        })?
        .change_context(PulsarPartitionObservationError::Lookup)?;
        Ok(match NonZeroU32::new(count) {
            Some(count) => ExternalPartitionSet::Partitioned(count),
            None => ExternalPartitionSet::Unpartitioned,
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "partition_observation_tests.rs"]
mod tests;
