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
    ClientConfigPresence, ClientConfigReaders, ClientConfigValue, EmitterEntityKind,
    ExternalAnswers, IngestorEntityKind,
};

/// Every client states the largest message its sockets admit, which has no default, and both
/// sides read it: a PULL ingestor's peers send messages through the driver's decoder, and a PUSH
/// emitter's peers send their handshake through it.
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
                ClientConfigReaders::Every,
            ),
            (
                "bind",
                ClientConfigPresence::Optional,
                ClientConfigValue::Boolean,
                ClientConfigReaders::Every,
            ),
            (
                "connect_timeout_ms",
                ClientConfigPresence::Optional,
                ClientConfigValue::Milliseconds,
                ClientConfigReaders::Every,
            ),
            (
                "max_message_size",
                ClientConfigPresence::Required,
                ClientConfigValue::PositiveInteger,
                ClientConfigReaders::Every,
            ),
            (
                "timeout_ms",
                ClientConfigPresence::Optional,
                ClientConfigValue::Milliseconds,
                ClientConfigReaders::Every,
            ),
        ]
    );
}

/// The message a peer is sending is held to the client's `max_message_size` on each connection,
/// and one that grows past it ends only that peer's connection. The number of connections has no
/// bound, so what all of them hold together stays declared unbounded.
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
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
            BufferBound::Unbounded,
        ]
    );
    assert!(buffers[1].holds.contains("unlimited connections"));
}

/// A PUSH socket reads only the handshake from a peer, so its `READY` command is what the
/// client's `max_message_size` holds on each connection.
#[test]
fn a_push_emitter_holds_each_peers_handshake_to_the_clients_max_message_size() {
    let buffers = ZeroMqPushEmitter::CAPABILITIES.bounds.buffers;

    assert_eq!(
        buffers
            .iter()
            .map(|buffer| buffer.bound)
            .collect::<Vec<_>>(),
        vec![
            BufferBound::Unbounded,
            BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
            BufferBound::Unbounded,
        ]
    );
    assert!(buffers[1].holds.contains("READY"));
    assert!(buffers[2].holds.contains("unlimited connections"));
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
