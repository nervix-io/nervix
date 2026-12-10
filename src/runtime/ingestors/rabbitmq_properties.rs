//! Generated evidence for RabbitMQ's declared delivery and its AMQP prefetch projection.
//!
//! Layer: harness.
//! - **Owns.** Checking the exact host settlement policy and AMQP consumer mode the plan carries.
//! - **Depends on.** The entrypoint planning fixture and the production composition.
//! - **Must not know.** A live broker, the AMQP connection or its channel.

use std::num::NonZeroU16;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::ParsedRetryPolicy;
use nervix_models::{
    CreateClientRabbitMq, IngestQuiesceMode, IngestorEntity, IngestorInstances, RabbitMqIngestMode,
    RabbitMqIngestor, RabbitMqQueueIngestor, RateLimits, RetryPolicy,
};

use super::*;
use crate::runtime::test_fixtures::named;

#[test]
fn bolero_rabbitmq_ingestor_plan() {
    bolero::check!().with_iterations(256).with_max_len(1024).for_each(|input| {
        let mut generator = Arbitrary::new(input, Domain::Vocabulary);
        let max = generator.entropy().boundary_biased(1..=u64::from(u16::MAX));
        let max = u16::try_from(max).assured("the chosen maximum is within the 16-bit AMQP count");
        let max = NonZeroU16::new(max).assured("the chosen maximum is positive");
        let retry_ms = generator.entropy().boundary_biased(1..=100);
        let wait_ms = generator.entropy().boundary_biased(1..=1000);
        let batch_ms = generator.entropy().boundary_biased(0..=100);
        let retry = RetryPolicy {
            backoff: format!("{retry_ms}ms"),
            max_backoff: "1s".into(),
        };
        let parsed = ParsedRetryPolicy {
            backoff: Duration::from_millis(retry_ms),
            max_backoff: Duration::from_secs(1),
        };
        let timeout = Duration::from_millis(wait_ms);
        let cases = [
            (
                RabbitMqIngestMode::NoAck,
                IngestorAckPolicy::None,
                RabbitMqConsumerMode::NoAck,
            ),
            (
                RabbitMqIngestMode::AckSequential {
                    timeout: format!("{wait_ms}ms"),
                    retry_policy: retry.clone(),
                },
                IngestorAckPolicy::Sequential { timeout, retry: parsed },
                RabbitMqConsumerMode::Ack { prefetch: NonZeroU16::MIN },
            ),
            (
                RabbitMqIngestMode::AckParallel {
                    max,
                    batch_timeout: format!("{batch_ms}ms"),
                    timeout: format!("{wait_ms}ms"),
                    retry_policy: retry,
                },
                IngestorAckPolicy::Parallel {
                    max_in_flight: NonZeroUsize::from(max),
                    batch_timeout: Duration::from_millis(batch_ms),
                    timeout,
                    retry: parsed,
                },
                RabbitMqConsumerMode::Ack { prefetch: max },
            ),
        ];
        let queue = generator.rabbitmq_queue_name();
        for (mode, host_policy, broker_mode) in cases {
            let client = Model::ClientRabbitMq(CreateClientRabbitMq {
                labels: Default::default(),
                name: named("broker"),
                mount: None,
                config: Default::default(),
            });
            let entity = IngestorEntity::RabbitMq(RabbitMqIngestor::Queue(RabbitMqQueueIngestor {
                client: named("broker"),
                queue: queue.clone(),
                instances: IngestorInstances::ONE,
                mode,
                rate_limits: RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            }));
            let plans = planned_entrypoints_for_test(
                &named("sales"),
                super::super::tests::transport_ingestor_models(entity, client),
            );
            let plan = plans.ingestors().next().assured("the fixture contains one ingestor");
            let IngestorInputPlan::Transport(TransportInputPlan {
                source: IngestorConnectorPlan::RabbitMq(RabbitMqIngestorStartPlan::Queue(queue)),
                ..
            }) = &plan.input
            else {
                panic!("the declared RabbitMQ queue must reach its own leaf");
            };
            assert_eq!(queue.acknowledgement(), host_policy);
            assert_eq!(queue.consumer_mode(), broker_mode);
        }
    });
}
