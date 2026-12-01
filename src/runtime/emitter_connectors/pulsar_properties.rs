//! What a Pulsar emitter's connector opens with, against what its statement declares.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that the plan a connector opens with, read back, is the declaration it
//!   was decided from.
//! - **Depends on.** Generated statements, the emitter decision and the plan's conversion at the
//!   composition root.
//! - **Must not know.** Connectors at work, brokers, tasks, or how a client's mounts are resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{convert::Infallible, num::NonZeroU64, time::Duration};

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::{AckConfirmation, BrokerPublishingMode, ResolvedClientConfig};
use nervix_models::{
    AckWindow, ClientConfigEntry, CreateClientPulsar, EmitterEntity, EmitterEntityKind,
    EmitterRetryPolicy, Model, PulsarEmitter, PulsarEmitterEntity, PulsarTopicName,
    PulsarTopicPublishingMode, RetryPolicy,
};

use super::{super::super::*, PulsarTopicEmitterConfig};

/// The bytes one case reads its statement from.
const CASE_BYTES: usize = 1024;

/// What a statement declares of the plan its connector opens with. A window of one record is what
/// `ACK SEQUENTIAL` and `ACK PARALLEL MAX 1` both declare, so it is held as the first.
#[derive(Debug, PartialEq, Eq)]
struct Declared {
    config: Vec<ClientConfigEntry>,
    topic: PulsarTopicName,
    partition_from_branch: bool,
    /// Absent for `NO ACK`.
    acknowledgement: Option<Acknowledgement>,
}

#[derive(Debug, PartialEq, Eq)]
struct Acknowledgement {
    window: AckWindow,
    timeout: Duration,
}

impl Declared {
    /// The declaration `config` was decided from.
    fn read_back(config: PulsarTopicEmitterConfig) -> Self {
        let acknowledgement = match config.mode {
            BrokerPublishingMode::NoAck => None,
            BrokerPublishingMode::Ack(AckConfirmation {
                max_in_flight,
                timeout,
            }) => {
                let records: u64 = max_in_flight.get().arch_into();
                let max = NonZeroU64::new(records).assured("a window holds at least one record");
                Some(Acknowledgement {
                    window: canonical(AckWindow::Parallel { max }),
                    timeout,
                })
            }
        };
        Self {
            config: config.config,
            topic: config.topic,
            partition_from_branch: config.partition_from_branch,
            acknowledgement,
        }
    }
}

fn canonical(window: AckWindow) -> AckWindow {
    match window {
        AckWindow::Parallel {
            max: NonZeroU64::MIN,
        } => AckWindow::Sequential,
        window => window,
    }
}

/// A duration as a statement writes it, and the time it stands for.
fn written_duration(arbitrary: &mut Arbitrary<'_>) -> (String, Duration) {
    let count = arbitrary.entropy().boundary_biased(1..=u64::from(u32::MAX));
    let (unit, length) = arbitrary.entropy().pick([
        ("ms", Duration::from_millis(1)),
        ("s", Duration::from_secs(1)),
        ("m", Duration::from_secs(60)),
        ("h", Duration::from_secs(3600)),
    ]);
    let count = u32::try_from(count).assured("the range above ends at u32::MAX");
    let time = length
        .checked_mul(count)
        .assured("u32::MAX hours fit a duration");
    (format!("{count}{unit}"), time)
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
            // What the property compares is read before the rest of the statement, which takes the
            // bytes an ordinary run has few of.
            let acknowledged = arbitrary.entropy().flag();
            let window = arbitrary.ack_window();
            let (ack_timeout, timeout) = written_duration(&mut arbitrary);
            let config = arbitrary.config_entries();
            let mut emitter =
                arbitrary.create_emitter_to(EmitterEntityKind::Pulsar(PulsarEmitterEntity::Topic));
            let EmitterEntity::Pulsar(PulsarEmitter::Topic(declared)) = emitter.connector.as_mut()
            else {
                panic!("the generator was asked for a Pulsar topic emitter");
            };
            let retry_policy = EmitterRetryPolicy {
                pacing: RetryPolicy {
                    backoff: "1ms".to_owned(),
                    max_backoff: "1s".to_owned(),
                },
                give_up_after: None,
            };
            declared.mode = if acknowledged {
                PulsarTopicPublishingMode::Ack {
                    window,
                    ack_timeout,
                    retry_policy,
                }
            } else {
                PulsarTopicPublishingMode::NoAck { retry_policy }
            };
            let expected = Declared {
                config: config.clone(),
                topic: declared.topic.clone(),
                partition_from_branch: emitter.envelope.partition_from_branch,
                acknowledgement: acknowledged.then(|| Acknowledgement {
                    window: canonical(window),
                    timeout,
                }),
            };
            let client = Model::ClientPulsar(CreateClientPulsar {
                labels: Default::default(),
                name: declared.client.clone(),
                mount: None,
                config,
            });

            let plan = EmitterStartPlan::decide(
                &emitter,
                EmitterClientModels {
                    client: Some(&client),
                    catalog_client: None,
                },
            )
            .assured("a statement with usable durations over its own client is planned")
            .resolve_clients(|client| {
                Ok::<_, Infallible>(ResolvedClientConfig {
                    entries: client.config.entries.clone(),
                    mounts: None,
                })
            })
            .assured("the resolution above cannot fail");
            let EmitterConnectorPlan::Pulsar(PulsarEmitterPlan::Topic(plan)) = plan.connector
            else {
                panic!("a Pulsar topic emitter is planned as one");
            };

            assert_eq!(Declared::read_back(plan.connector_config()), expected);
        });
}
