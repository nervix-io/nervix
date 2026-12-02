//! Tests of what the ZeroMQ vocabulary declares about its peers' answers.
//!
//! Layer: test harness.
//! - **Owns.** The ZeroMQ pull ingestor's and push emitter's answer, outcome and external-code
//!   declarations, checked through the public entity kinds.
//! - **Depends on.** ZeroMQ entity kinds and the shared declaration types.
//! - **Must not know.** The ZeroMQ driver, or how a socket is bound, connected, read or written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::{EmitterEntityKind, ExternalAnswers, IngestorEntityKind};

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
