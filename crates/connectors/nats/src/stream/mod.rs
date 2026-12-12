//! The JetStream entities: the `NATS STREAM` ingestor and emitter, each in a module of its own, and
//! the pull the ingestor reads through.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The public surface of the two `NATS STREAM` entities: the plan each opens from, the
//!   ingestor's messages, positions and errors, and the refusal a pull request can end with.
//! - **Depends on.** Its `emitter`, `ingestor` and `pull` modules, and through them the connector
//!   contract, vocabulary values, the `subject` module's client connections and message headers,
//!   `error-stack`, the primitives boundary, and `async-nats`' JetStream API.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]

mod emitter;
mod ingestor;
mod pull;

pub use emitter::{NatsStreamEmitter, NatsStreamEmitterConfig};
pub use ingestor::{
    NatsPullRefusal, NatsStreamIngestor, NatsStreamIngestorError, NatsStreamIngestorMessage,
    NatsStreamIngestorPlan, NatsStreamIngestorPosition,
};
use nervix_models::{NatsConsumerName, NatsStreamName};

const STREAM_LABEL: &str = NatsStreamName::DECLARATION.label;
const CONSUMER_LABEL: &str = NatsConsumerName::DECLARATION.label;

pub(super) const STREAM_ENTITY: &str =
    lookup_label(&lookup_label_bytes::<{ STREAM_LABEL.len() }>(STREAM_LABEL));
pub(super) const CONSUMER_ENTITY: &str = lookup_label(&lookup_label_bytes::<
    { CONSUMER_LABEL.len() },
>(CONSUMER_LABEL));

/// The vocabulary's external-name labels use snake case. Lookups display the connector in upper
/// case followed by the name of the external entity, with spaces between words.
const fn lookup_label_bytes<const N: usize>(label: &str) -> [u8; N] {
    let source = label.as_bytes();
    let mut display = [b' '; N];
    let mut connector = true;
    let mut index = 0;
    while index < N {
        let byte = source[index];
        if byte == b'_' {
            connector = false;
        } else if connector {
            display[index] = byte.to_ascii_uppercase();
        } else {
            display[index] = byte;
        }
        index += 1;
    }
    display
}

const fn lookup_label(bytes: &[u8]) -> &str {
    match str::from_utf8(bytes) {
        Ok(label) => label,
        Err(_) => panic!("changing ASCII case and separators preserves the declared label's UTF-8"),
    }
}
