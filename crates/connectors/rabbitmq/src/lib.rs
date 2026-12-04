//! The RabbitMQ connector: the `RABBITMQ QUEUE` ingestor and emitter, and the `RABBITMQ EXCHANGE`
//! emitter.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The three entities with the plan each opens from, the one way a connection of either
//!   direction reaches its broker, the one reading of the broker's answers, the emitters' one
//!   publisher, and the network-free check of a client's configuration.
//! - **Depends on.** The connector contract, vocabulary values, the node's DNS resolver, the
//!   primitives boundary, the recovery classes, `error-stack`, and its driver stack: `lapin` with
//!   its `async-rs` runtime, Rustls's PEM and alert types, `socket2`, `url` and `futures-util`'s
//!   streams.
//! - **Must not know.** Configuration Models or Plexus, graph routing, registry state, placement,
//!   the host's retry policy, how a host shows or measures a wait, or another connector
//!   implementation.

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
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns a concrete connector and its driver")
)]

pub mod exchange;
pub mod queue;
pub use exchange::*;
pub use queue::*;

mod address;
mod answer;
mod channel_closure;
mod connection;
mod offline_config;
mod publisher;
#[cfg(test)]
mod stand_in_broker;
pub use connection::RabbitMqConnectError;
use nervix_models::ConnectorKind;
pub use offline_config::validate_client_configuration;

/// The connector of every entity this crate implements, as the vocabulary declares it.
///
/// Every report and label of the crate names the connector by this kind's keyword, `RABBITMQ`, and
/// an entity by its own kind's phrase, such as `RABBITMQ QUEUE`, so no spelling of either is
/// written here a second time.
const CONNECTOR: ConnectorKind = ConnectorKind::RabbitMq;

/// How every report of this crate names its connector, as the checks of its reports expect it.
#[cfg(test)]
const RABBITMQ: &str = "RABBITMQ";

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::IngestorConnector as _;

    use super::*;

    /// The connector the crate's reports name is the one each of its entities declares.
    #[test]
    fn every_entity_belongs_to_the_connector_the_crate_names() {
        assert_eq!(RabbitMqQueueIngestor::KIND.connector(), CONNECTOR);
        assert_eq!(RabbitMqQueueEmitter::KIND.connector(), CONNECTOR);
        assert_eq!(RabbitMqExchangeEmitter::KIND.connector(), CONNECTOR);
        assert_eq!(CONNECTOR.keyword(), RABBITMQ);
        assert_eq!(CONNECTOR.to_string(), RABBITMQ);
        assert_eq!(RabbitMqQueueIngestor::KIND.phrase(), "RABBITMQ QUEUE");
        assert_eq!(RabbitMqQueueEmitter::KIND.phrase(), "RABBITMQ QUEUE");
        assert_eq!(RabbitMqExchangeEmitter::KIND.phrase(), "RABBITMQ EXCHANGE");
    }
}
