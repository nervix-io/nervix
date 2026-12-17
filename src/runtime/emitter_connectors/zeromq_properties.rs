//! The socket settings carried from a ZeroMQ emitter declaration to its connector.
//!
//! Layer: test harness.
//! - **Owns.** The complete read-back of the ZeroMQ push plan's client entries and the node's
//!   listener accept retry delay.
//! - **Depends on.** Generated declarations and the production plan conversion.
//! - **Must not know.** Socket I/O, host retries, or how to resolve a mount.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use nervix_models::{
    ClientConfigEntry, CreateClientZeroMq, EmitterEntity, EmitterEntityKind, Model, ZeroMqEmitter,
    ZeroMqEmitterEntity, ZeroMqPushPublishingMode,
};

use super::{
    super::broker_publication_properties::{BrokerCase, planned},
    EmitterConnectorPlan, ZeroMqEmitterPlan, ZeroMqPushEmitterConfig,
};

/// The most bytes one case reads its declaration from.
const CASE_BYTES: usize = 256;

fn client_entries(entropy: &mut Entropy<'_>) -> Vec<ClientConfigEntry> {
    let port = entropy.boundary_biased(1..=u64::from(u16::MAX));
    let address = match entropy.byte() % 4 {
        0 => format!("tcp://127.0.0.1:{port}"),
        1 => format!("tcp://[::1]:{port}"),
        2 => format!("tcp://broker.example.invalid:{port}"),
        _ => format!("ipc:///tmp/nervix-{port}.sock"),
    };
    // Every client states the largest message its sockets admit, at most one allocation's bytes.
    let largest_message = u64::try_from(isize::MAX)
        .assured("isize::MAX is positive and fits u64 on every supported target");
    let max_message_size = entropy.boundary_biased(1..=largest_message);
    let mut entries = vec![
        ClientConfigEntry {
            key: "addr".to_owned(),
            value: address,
        },
        ClientConfigEntry {
            key: "max_message_size".to_owned(),
            value: max_message_size.to_string(),
        },
    ];
    let bind = entropy.pick([None, Some("TRUE"), Some("False")]);
    if let Some(bind) = bind {
        entries.push(ClientConfigEntry {
            key: "bind".to_owned(),
            value: bind.to_owned(),
        });
    }
    for key in ["connect_timeout_ms", "timeout_ms"] {
        if entropy.flag() {
            let milliseconds = entropy.boundary_biased(1..=60_000);
            entries.push(ClientConfigEntry {
                key: key.to_owned(),
                value: milliseconds.to_string(),
            });
        }
    }
    // A listening client states the most connections its socket holds, up to the largest count the
    // machine can represent, and how long each of its peers has for its handshake. A connecting
    // client states neither.
    if let Some(bind) = bind
        && bind.eq_ignore_ascii_case("true")
    {
        let most_connections =
            u64::try_from(usize::MAX).assured("usize::MAX fits u64 on every supported target");
        let max_connections = entropy.boundary_biased(1..=most_connections);
        entries.push(ClientConfigEntry {
            key: "max_connections".to_owned(),
            value: max_connections.to_string(),
        });
        let handshake_timeout = entropy.boundary_biased(1..=60_000);
        entries.push(ClientConfigEntry {
            key: "handshake_timeout_ms".to_owned(),
            value: handshake_timeout.to_string(),
        });
    }
    let rotation = entropy.count(entries.len());
    entries.rotate_left(rotation);
    entries
}

#[test]
fn bolero_zeromq_push_plan_keeps_socket_settings_in_order() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let entries = client_entries(arbitrary.entropy());
            let mut emitter =
                arbitrary.create_emitter_to(EmitterEntityKind::ZeroMq(ZeroMqEmitterEntity::Push));
            let EmitterEntity::ZeroMq(ZeroMqEmitter::Push(declared)) = emitter.connector.as_mut()
            else {
                panic!("the generator was asked for a ZeroMQ push emitter");
            };
            declared.mode = ZeroMqPushPublishingMode::NoAck {
                retry_policy: BrokerCase::retry_policy(),
            };
            let client = Model::ClientZeroMq(CreateClientZeroMq {
                labels: Default::default(),
                name: declared.client.clone(),
                mount: None,
                config: entries.clone().into(),
            });
            let EmitterConnectorPlan::ZeroMq(ZeroMqEmitterPlan::Push(plan)) =
                planned(&emitter, &client)
            else {
                panic!("a ZeroMQ push emitter is planned as one");
            };

            let accept_retry_delay =
                Duration::from_millis(arbitrary.entropy().boundary_biased(1..=120_000));
            let ZeroMqPushEmitterConfig {
                config,
                accept_retry_delay: carried,
            } = plan.connector_config(accept_retry_delay);
            assert_eq!(config, entries);
            assert_eq!(carried, accept_retry_delay);
            assert_eq!(plan.batch, emitter.batch);
        });
}
