//! Kafka topic ingestor composition from its typed start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** Converting the decided Kafka topic plan to its connector's plan, with the committed
//!   external partition assignment, and naming the domain offsets an ingestor that keeps its
//!   positions in its domain keeps them in.
//! - **Depends on.** The composition path, the domain offsets of a unit, the Kafka connector and
//!   the decided start plan.
//! - **Must not know.** The Kafka driver, how domain offsets are kept or committed, Plexus parsing,
//!   registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_connector::{
    IngestorAckPolicy, IngestorConnector as _, IngestorHost, ResolvedClientConfig,
};
use nervix_connector_kafka::{
    KafkaGroupCommit, KafkaTopicIngestor, KafkaTopicIngestorOffsetMode, KafkaTopicIngestorPlan,
    KafkaTopicIngestorSettings,
};
use nervix_models::ClientConfigEntry;

use super::{
    super::*,
    IngestorStartError,
    composition::{BrokerLoop, ComposedUnit, IngestorComposition, UnitServices},
    domain_offsets::{KeptOffsets, UnitDomainOffsets},
};

const _: () = assert!(matches!(
    KafkaTopicIngestor::KIND,
    nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic)
));

impl KafkaTopicIngestorStartPlan {
    /// The plan the connector of the unit of `ingestor` opens with, whose client this node rendered
    /// as `entries`.
    fn into_connector_plan(
        self,
        ingestor: &IngestorSpec,
        acknowledgement: IngestorAckPolicy,
        settings: KafkaTopicIngestorSettings,
        entries: Vec<ClientConfigEntry>,
    ) -> KafkaTopicIngestorPlan {
        let offset_mode = match self.offsets {
            KafkaOffsetPlan::ConsumerGroup { group, start_at } => {
                KafkaTopicIngestorOffsetMode::ConsumerGroup {
                    group_id: group.as_str().to_string(),
                    commit: KafkaGroupCommit::for_acknowledgement(acknowledgement),
                    start_at,
                    committed_partitions: self.committed_partitions,
                }
            }
            KafkaOffsetPlan::Domain(_) => KafkaTopicIngestorOffsetMode::Domain {
                group_id: format!(
                    "nervix_domain_{}_{}",
                    ingestor.domain.as_str(),
                    ingestor.name.as_str(),
                ),
            },
        };
        KafkaTopicIngestorPlan {
            settings,
            config: entries,
            topic: self.topic,
            offset_mode,
        }
    }
}

impl IngestorComposition for KafkaTopicIngestorStartPlan {
    type Connector = KafkaTopicIngestor;
    type Loop = BrokerLoop;
    type Client = ResolvedClientConfig;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    fn acknowledgement(&self) -> IngestorAckPolicy {
        match self.acknowledgement {
            Some(policy) => policy.host_policy(),
            None => IngestorAckPolicy::None,
        }
    }

    /// The offsets a domain-offset ingestor reads and commits reach its connector through its host
    /// handle, never in its plan, and only on the node that originates them.
    async fn services(
        &self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<UnitServices, IngestorStartError> {
        let mut services = UnitServices::default();
        if let KafkaOffsetPlan::Domain(placement) = &self.offsets {
            let kept = KeptOffsets {
                topic: self.topic.as_str(),
                instances: self.instances,
                originating_node: placement.primary_node.as_ref(),
            };
            services.domain_offsets = Some(UnitDomainOffsets::prepare(unit, kept)?);
        }
        Ok(services)
    }

    async fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: ResolvedClientConfig,
        _host: &IngestorHost,
    ) -> error_stack::Result<KafkaTopicIngestorPlan, IngestorStartError> {
        Ok(self.into_connector_plan(
            unit.ingestor,
            unit.acknowledgement,
            unit.runtime.inner.connector_host.kafka,
            client.entries,
        ))
    }
}

#[cfg(test)]
#[path = "kafka_properties.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod properties;
