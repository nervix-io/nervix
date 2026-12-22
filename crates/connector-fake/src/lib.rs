//! Scripted connectors for tests of Nervix hosts.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Scripted transport answers, scripted host services behind both host handles,
//!   complete observations of connector-boundary values, and private key files a copy mistake
//!   damaged, with the check that a failure shows nothing they hold.
//! - **Depends on.** The connector contract, vocabulary, Arrow, the node resolver's type and
//!   selected execution primitives.
//! - **Must not know.** Server runtime types, graph planning, registry state or real drivers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "scripted fixtures are dev-dependencies outside product execution"
    )
)]

mod damaged_key_file;
mod emitter;
mod emitter_host;
mod ingestor;
mod ingestor_entity;
mod ingestor_host;
mod pooled_client;
mod provisioned_entity;
mod websocket_signaling;

pub use damaged_key_file::*;
pub use emitter::*;
pub use emitter_host::*;
pub use ingestor::*;
pub use ingestor_entity::*;
pub use ingestor_host::*;
pub use pooled_client::*;
pub use provisioned_entity::*;
pub use websocket_signaling::FakeWebsocketSignalingHost;

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod host_tests;
