//! Tests of what the ZeroMQ vocabulary declares about its client keys, its buffers and its peers'
//! answers.
//!
//! Layer: test harness.
//! - **Owns.** The ZeroMQ client's key contract, the buffers its pull ingestor and push emitter
//!   declare, and their answer, outcome and external-code declarations, checked through the public
//!   entity kinds.
//! - **Depends on.** ZeroMQ entity kinds and the shared declaration types.
//! - **Must not know.** The ZeroMQ driver, or how a socket is bound, connected, read or written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::{
    ClientConfigChoice, ClientConfigEntry, ClientConfigPresence, ClientConfigReaders,
    ClientConfigSchemaError, ClientConfigValue, EmitterEntityKind, ExternalAnswers,
    IngestorEntityKind,
};

fn entries(values: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
    values
        .iter()
        .map(|(key, value)| ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        })
        .collect()
}

/// Every client states the largest message its sockets admit, which has no default, and both
/// sides read it: a PULL ingestor's peers send messages through the driver's decoder, and a PUSH
/// emitter's peers send their handshake through it. A listening client also states how many
/// connections its sockets hold.
#[test]
fn every_client_states_the_largest_message_its_sockets_admit() {
    let keys: Vec<(
        &str,
        ClientConfigPresence,
        ClientConfigValue,
        ClientConfigReaders,
    )> = CreateClientZeroMq::<u64>::DECLARATION
        .config
        .keys()
        .iter()
        .map(|key| (key.name, key.presence, key.value, key.readers))
        .collect();

    assert_eq!(
        keys,
        vec![
            (
                "addr",
                ClientConfigPresence::Required,
                ClientConfigValue::String,
                ClientConfigReaders::All,
            ),
            (
                "bind",
                ClientConfigPresence::Optional,
                ClientConfigValue::Boolean,
                ClientConfigReaders::All,
            ),
            (
                "connect_timeout_ms",
                ClientConfigPresence::Optional,
                ClientConfigValue::Milliseconds,
                ClientConfigReaders::All,
            ),
            (
                "max_connections",
                ClientConfigPresence::Required,
                ClientConfigValue::PositiveInteger,
                ClientConfigReaders::All,
            ),
            (
                "max_message_size",
                ClientConfigPresence::Required,
                ClientConfigValue::PositiveInteger,
                ClientConfigReaders::All,
            ),
            (
                "timeout_ms",
                ClientConfigPresence::Optional,
                ClientConfigValue::Milliseconds,
                ClientConfigReaders::All,
            ),
        ]
    );
}

/// `max_connections` is required exactly while the client listens: a listening socket's peers
/// connect to it, while a connecting socket opens its one connection itself. A Boolean listens in
/// any case.
#[test]
fn a_listening_client_states_how_many_connections_its_sockets_hold() {
    let schema = CreateClientZeroMq::<u64>::DECLARATION.config;
    let max_connections = schema
        .keys()
        .iter()
        .find(|key| key.name == "max_connections")
        .map(|key| key.choice);
    assert_eq!(
        max_connections,
        Some(Some(ClientConfigChoice {
            selector: "bind",
            choices: &["true"],
        }))
    );
    for bind in ["true", "TRUE"] {
        schema
            .validate(&entries(&[
                ("addr", "tcp://127.0.0.1:5555"),
                ("bind", bind),
                ("max_connections", "16"),
                ("max_message_size", "1024"),
            ]))
            .expect("a listening client states its connection limit");
        let missing = schema
            .validate(&entries(&[
                ("addr", "tcp://127.0.0.1:5555"),
                ("bind", bind),
                ("max_message_size", "1024"),
            ]))
            .expect_err("a listening client states how many connections it holds");
        assert_eq!(
            missing.current_context(),
            &ClientConfigSchemaError::MissingRequired {
                key: "max_connections"
            }
        );
    }
    for bind in [Some("false"), None] {
        let mut connecting = vec![
            ("addr", "tcp://127.0.0.1:5555"),
            ("max_message_size", "1024"),
        ];
        if let Some(bind) = bind {
            connecting.push(("bind", bind));
        }
        schema
            .validate(&entries(&connecting))
            .expect("a connecting client needs no connection limit");
        connecting.push(("max_connections", "16"));
        let refused = schema
            .validate(&entries(&connecting))
            .expect_err("a connecting client holds the one connection it opens");
        assert_eq!(
            refused.current_context(),
            &ClientConfigSchemaError::RequiresChoice {
                key: "max_connections",
                selector: "bind",
                choices: &["true"],
            }
        );
    }
}

/// The message a peer is sending is held to the client's `max_message_size` on each connection,
/// and one that grows past it ends only that peer's connection. A listening socket holds at most
/// `max_connections` connections, and one beyond them is closed at once, so what all of them hold
/// together is bounded too.
#[test]
fn a_pull_ingestor_holds_each_peers_message_to_the_clients_max_message_size() {
    let buffers = ZeroMqPullIngestor::CAPABILITIES.bounds.buffers;

    assert_eq!(
        buffers
            .iter()
            .map(|buffer| buffer.bound)
            .collect::<Vec<_>>(),
        vec![
            BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_connections"),
                overflow: BufferOverflow::RefuseRequest,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
        ]
    );
    assert!(buffers[0].holds.contains("closed at once"));
    assert!(
        buffers[1]
            .holds
            .contains("at most max_connections connections")
    );
}

/// A PUSH socket holds one message at a time, the record's own bytes, which a send hands to the
/// driver and waits for it to write. It reads only the handshake from a peer, so its `READY`
/// command is what the client's `max_message_size` holds on each connection, across at most
/// `max_connections` connections of a listening socket. After the handshake it reads only the
/// PING commands of a peer's heartbeats, which it skips while it holds at most one of them, the
/// longest ZMTP 3.1 allows, and anything else ends that peer's connection.
#[test]
fn a_push_emitter_holds_one_message_and_each_peers_handshake_and_heartbeat() {
    let buffers = ZeroMqPushEmitter::CAPABILITIES.bounds.buffers;

    assert_eq!(
        buffers
            .iter()
            .map(|buffer| buffer.bound)
            .collect::<Vec<_>>(),
        vec![
            BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "message",
                },
                overflow: BufferOverflow::Backpressure,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_connections"),
                overflow: BufferOverflow::RefuseRequest,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
            BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(32),
                overflow: BufferOverflow::CloseSession,
            },
        ]
    );
    assert!(buffers[0].holds.contains("without copying"));
    assert!(buffers[2].holds.contains("READY"));
    assert!(
        buffers[2]
            .holds
            .contains("at most max_connections connections")
    );
    assert!(buffers[3].holds.contains("PING"));
    assert!(buffers[3].holds.contains("without answering"));
}

/// No ZeroMQ entity declares data in transit without a bound.
#[test]
fn no_zeromq_buffer_is_unbounded() {
    let buffers = ZeroMqPullIngestor::CAPABILITIES
        .bounds
        .buffers
        .iter()
        .chain(ZeroMqPushEmitter::CAPABILITIES.bounds.buffers);
    for buffer in buffers {
        assert_ne!(buffer.bound, BufferBound::Unbounded, "{}", buffer.holds);
    }
}

/// A PULL socket's peers push frames and never answer one, so the ingestor has no answer to
/// classify: every failed bind, connect or receive is transient, and it verifies no entity.
#[test]
fn a_pull_ingestor_declares_that_its_peers_answer_nothing() {
    let pull = IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull);

    assert_eq!(pull.external_answers(), ExternalAnswers::None);
    assert!(
        pull.external_outcomes().is_empty(),
        "an entity whose peer answers nothing declares no outcome for an answer"
    );
}

/// A PUSH socket hands frames to its peer, which answers none of them, so the emitter has no
/// answer to classify and no code to give an error route: every failed connect or send is
/// transient, no record is rejected and it verifies no entity.
#[test]
fn a_push_emitter_declares_that_its_peer_answers_nothing() {
    let push = EmitterEntityKind::ZeroMq(ZeroMqEmitterEntity::Push);

    assert_eq!(push.external_answers(), ExternalAnswers::None);
    assert_eq!(
        push.capabilities().external_code,
        None,
        "an entity whose peer answers nothing declares no code for an answer"
    );
}
