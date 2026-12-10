//! What a Pulsar emitter's connector opens with, against what its statement declares.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that the plan a connector opens with, read back, is the declaration it
//!   was decided from.
//! - **Depends on.** The declaration a broker emitter's property generates and reads back, and the
//!   plan's conversion at the composition root.
//! - **Must not know.** Connectors at work, brokers, tasks, or how a client's mounts are resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{
    CreateClientPulsar, EmitterEntity, EmitterEntityKind, Model, PulsarEmitter,
    PulsarEmitterEntity, PulsarTopicPublishingMode,
};

use super::{
    super::{
        super::*,
        broker_publication_properties::{
            Acknowledgement, BrokerCase, CASE_BYTES, Declared, planned,
        },
    },
    PulsarTopicEmitterConfig,
};

impl From<PulsarTopicEmitterConfig> for Declared<nervix_models::PulsarTopicName> {
    /// The declaration `config` was decided from.
    fn from(config: PulsarTopicEmitterConfig) -> Self {
        Self {
            config: config.config,
            topic: config.topic,
            partition_from_branch: config.partition_from_branch,
            acknowledgement: Acknowledgement::read_back(config.mode),
        }
    }
}

/// The plan a connector opens with, read back, is what its statement declares: the client's
/// entries in their order, the topic, `PARTITION FROM BRANCH`, and either `NO ACK` or the exact
/// acknowledgement window and timeout.
#[test]
fn bolero_the_plan_a_pulsar_connector_opens_with_reads_back_as_its_declaration() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let case = BrokerCase::read(&mut arbitrary);
            let mut emitter =
                arbitrary.create_emitter_to(EmitterEntityKind::Pulsar(PulsarEmitterEntity::Topic));
            let EmitterEntity::Pulsar(PulsarEmitter::Topic(declared)) = emitter.connector.as_mut()
            else {
                panic!("the generator was asked for a Pulsar topic emitter");
            };
            declared.mode = if case.acknowledged {
                PulsarTopicPublishingMode::Ack {
                    window: case.window,
                    ack_timeout: case.ack_timeout.clone(),
                    retry_policy: BrokerCase::retry_policy(),
                }
            } else {
                PulsarTopicPublishingMode::NoAck {
                    retry_policy: BrokerCase::retry_policy(),
                }
            };
            let client = Model::ClientPulsar(CreateClientPulsar {
                labels: Default::default(),
                name: declared.client.clone(),
                mount: None,
                config: case.config.clone().into(),
            });
            let expected = case.declares(
                declared.topic.clone(),
                emitter.envelope.partition_from_branch,
            );

            let EmitterConnectorPlan::Pulsar(PulsarEmitterPlan::Topic(plan)) =
                planned(&emitter, &client)
            else {
                panic!("a Pulsar topic emitter is planned as one");
            };

            assert_eq!(Declared::from(plan.connector_config()), expected);
        });
}
