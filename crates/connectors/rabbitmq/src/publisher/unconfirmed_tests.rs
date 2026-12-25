//! The `NO ACK` write through its production owner, against a stand-in broker.
//!
//! Layer: test harness.
//! - **Owns.** Checks that a `NO ACK` write is delivered by the one round trip that ends it, that
//!   the broker's return or size refusal rejects its message alone, and that a round trip the
//!   broker never answers or a connection that is lost leaves the write unresolved, with its typed
//!   cause.
//! - **Depends on.** The shared publisher, its test fixtures and the stand-in broker.
//! - **Must not know.** The host, its retry policy or a real broker.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerPublishingMode, ClientConfigKey, DeadlineElapsed, EmitterFinish, EmitterRecord,
    EmitterResume, EmitterWriteError,
};
use nervix_models::{
    ClientConfigEntry, ExternalErrorCode, MessageErrorOperation, RejectedErrorClass,
};

use super::{
    RabbitMqDestination, RabbitMqPublisher, RabbitMqPublisherConfig,
    tests::{
        attached_code, emitter_description, exchange, no_route, queue, record, settled, timeout_ms,
    },
};
use crate::{
    RABBITMQ,
    answer::BrokerAnswer,
    stand_in_broker::{LiteralAddressResolver, Script, StandInBroker, Step},
};

/// The `max_message_size` of the broker that refuses a body for its size.
const MAX_MESSAGE_SIZE: usize = 1000;

/// A `NO ACK` publisher to `destination` on the stand-in `broker`, whose client also sets `entries`,
/// connected and with its destination found.
async fn verified_publisher(
    broker: &StandInBroker,
    resolver: &LiteralAddressResolver,
    destination: RabbitMqDestination,
    entries: Vec<ClientConfigEntry>,
) -> RabbitMqPublisher {
    let mut config = broker.client();
    config.extend(entries);
    let mut publisher = RabbitMqPublisher::open(
        RabbitMqPublisherConfig {
            config,
            destination,
            mode: BrokerPublishingMode::NoAck,
        },
        resolver.dns.clone(),
    )
    .assured("the stand-in's client entries are valid");
    let resumed = publisher.resume().await;
    assert!(matches!(resumed, Ok(EmitterResume::Ready)), "{resumed:?}");
    let verification = publisher
        .verify_destination()
        .assured("a resumed publisher has its destination to look up");
    let verified = verification.await;
    assert!(verified.is_ok(), "{verified:?}");
    publisher
}

/// The record `index`, whose body is `body`.
fn carrying(index: usize, body: &[u8]) -> EmitterRecord {
    let mut record = record(index, 0);
    record.payload = body.to_vec();
    record
}

/// The mandatory record `index`, whose body is `body`, that an exchange routes by `routing_key`.
fn routed(index: usize, routing_key: &str, body: &[u8]) -> EmitterRecord {
    let mut record = carrying(index, body);
    record.envelope.routing_key = Some(routing_key.to_string());
    record.envelope.mandatory = true;
    record
}

fn bodies(bodies: &[&[u8]]) -> Vec<Vec<u8>> {
    let mut owned = Vec::with_capacity(bodies.len());
    for body in bodies {
        owned.push(body.to_vec());
    }
    owned
}

/// A `NO ACK` write puts its messages on the channel and asks for one round trip, which the broker
/// answers only after it took every message written before it: that answer delivers the write, and
/// the channel stays for the next one.
#[nervix_primitives::test]
async fn a_no_ack_write_is_delivered_by_the_one_round_trip_that_ends_it() {
    let resolver = LiteralAddressResolver::load().await;
    let broker = StandInBroker::start(vec![Script::ACCEPTING]).await;
    let mut publisher = verified_publisher(&broker, &resolver, queue(), Vec::new()).await;

    let first = publisher
        .publish(vec![
            carrying(0, b"first"),
            carrying(1, b"second"),
            carrying(2, b"third"),
        ])
        .await;
    assert_eq!(settled(first), (vec![0, 1, 2], Vec::new()));
    let next = publisher.publish(vec![carrying(3, b"fourth")]).await;
    assert_eq!(settled(next), (vec![3], Vec::new()));
    assert!(!publisher.needs_resume());
    assert!(matches!(publisher.finish(), Ok(EmitterFinish::NothingHeld)));

    drop(publisher);
    let served = broker.every_connection_ended().await;
    assert_eq!(
        served.took,
        bodies(&[b"first", b"second", b"third", b"fourth"])
    );
    // One round trip for each write, however many messages it carries.
    assert_eq!(served.qos_requests, 2);
}

/// A message the broker returns unrouted reaches the client ahead of the answer to the round trip,
/// so the write rejects that message's record alone, with the broker's reply code, and delivers the
/// rest.
#[nervix_primitives::test]
async fn a_no_ack_write_rejects_the_message_the_broker_returns_and_delivers_the_rest() {
    let resolver = LiteralAddressResolver::load().await;
    let script = Script {
        unrouted_key: Some("order.unrouted"),
        ..Script::ACCEPTING
    };
    let broker = StandInBroker::start(vec![script]).await;
    let mut publisher = verified_publisher(&broker, &resolver, exchange(), Vec::new()).await;

    let written = publisher
        .publish(vec![
            routed(0, "order.created", b"first"),
            routed(1, "order.unrouted", b"second"),
            routed(2, "order.created", b"third"),
        ])
        .await;

    let parts = written.into_parts();
    assert!(parts.infrastructure_error.is_none());
    let delivered: Vec<usize> = parts.delivered.iter().map(|id| id.index()).collect();
    assert_eq!(delivered, vec![0, 2]);
    let [rejected] = parts.rejected.as_slice() else {
        panic!("the broker returned exactly one message");
    };
    assert_eq!(rejected.id.index(), 1);
    assert_eq!(rejected.error.class, RejectedErrorClass::Refused);
    assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
    assert_eq!(rejected.error.external_code, ExternalErrorCode::new("312"));
    assert_eq!(rejected.error.message, no_route());

    drop(publisher);
    let served = broker.every_connection_ended().await;
    assert_eq!(served.took, bodies(&[b"first", b"third"]));
}

/// The broker refuses a body above its `max_message_size` by closing the channel it arrived on, and
/// discards what followed it there. The write rejects that message's record alone, keeps what the
/// broker took before it, and writes the discarded messages again on a new channel of the same
/// connection, so the broker takes each of them once.
#[nervix_primitives::test]
async fn a_no_ack_write_rejects_the_body_the_broker_refuses_for_its_size_and_writes_the_rest_again()
{
    let resolver = LiteralAddressResolver::load().await;
    let script = Script {
        max_message_size: Some(MAX_MESSAGE_SIZE),
        ..Script::ACCEPTING
    };
    let broker = StandInBroker::start(vec![script]).await;
    let mut publisher = verified_publisher(&broker, &resolver, queue(), Vec::new()).await;
    let oversized = vec![b'o'; 2 * MAX_MESSAGE_SIZE];

    let written = publisher
        .publish(vec![
            carrying(0, b"first"),
            carrying(1, &oversized),
            carrying(2, b"third"),
            carrying(3, b"fourth"),
        ])
        .await;

    let parts = written.into_parts();
    assert!(parts.infrastructure_error.is_none());
    let delivered: Vec<usize> = parts.delivered.iter().map(|id| id.index()).collect();
    assert_eq!(delivered, vec![0, 2, 3]);
    let [rejected] = parts.rejected.as_slice() else {
        panic!("the broker refused exactly one message");
    };
    assert_eq!(rejected.id.index(), 1);
    assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
    assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
    assert_eq!(rejected.error.external_code, ExternalErrorCode::new("406"));
    assert_eq!(
        rejected.error.message,
        "message body of 2000 bytes exceeds the broker's max_message_size of 1000 bytes"
    );
    assert!(
        !publisher.needs_resume(),
        "the refusal left the connection open"
    );

    drop(publisher);
    let served = broker.every_connection_ended().await;
    assert_eq!(served.took, bodies(&[b"first", b"third", b"fourth"]));
}

/// An unanswered round trip reports the messages the channel wrote and keeps the elapsed deadline
/// as its typed cause.
#[nervix_primitives::test]
async fn a_no_ack_round_trip_the_broker_never_answers_fails_the_write_within_timeout_ms() {
    let resolver = LiteralAddressResolver::load().await;
    let broker = StandInBroker::start(vec![Script::qos(Step::Ignore)]).await;
    let mut publisher = verified_publisher(&broker, &resolver, queue(), timeout_ms("100")).await;

    let written = publisher
        .publish(vec![carrying(0, b"first"), carrying(1, b"second")])
        .await;
    broker.left_unanswered().await;

    let parts = written.into_parts();
    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
    let lost: Vec<usize> = parts.lost_in_flight.iter().map(|id| id.index()).collect();
    assert_eq!(lost, vec![0, 1]);
    let failure = parts
        .infrastructure_error
        .assured("a round trip that ran out of timeout_ms fails the write");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: RABBITMQ
        }
    );
    let elapsed = failure
        .downcast_ref::<DeadlineElapsed>()
        .copied()
        .assured("the elapsed deadline stays the typed cause");
    assert_eq!(
        (elapsed.key, elapsed.bound),
        (&ClientConfigKey::TIMEOUT, Duration::from_millis(100))
    );
    assert_eq!(
        emitter_description(&failure).as_deref(),
        Some("the round trip that ends a NO ACK write did not finish within timeout_ms 100ms")
    );

    drop(publisher);
    let served = broker.every_connection_ended().await;
    // The broker took both messages, and only the answer that would have delivered them is missing,
    // which is why a retry can repeat them.
    assert_eq!(served.took, bodies(&[b"first", b"second"]));
}

/// A connection lost before the broker answers the round trip reports the messages the channel
/// wrote. The driver's failure stays its typed cause and carries no broker reply code.
#[nervix_primitives::test]
async fn a_no_ack_write_whose_connection_is_lost_keeps_the_drivers_failure() {
    let resolver = LiteralAddressResolver::load().await;
    let broker = StandInBroker::start(vec![Script::qos(Step::HangUp)]).await;
    let mut publisher = verified_publisher(&broker, &resolver, queue(), Vec::new()).await;

    let written = publisher
        .publish(vec![carrying(0, b"first"), carrying(1, b"second")])
        .await;

    let parts = written.into_parts();
    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
    let lost: Vec<usize> = parts.lost_in_flight.iter().map(|id| id.index()).collect();
    assert_eq!(lost, vec![0, 1]);
    let failure = parts
        .infrastructure_error
        .assured("a lost connection fails the write");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: RABBITMQ
        }
    );
    assert!(BrokerAnswer::beneath(&failure).is_none());
    assert!(attached_code(&failure).is_none());
    let driver = failure
        .downcast_ref::<lapin::Error>()
        .assured("the driver's failure stays typed");
    assert_eq!(emitter_description(&failure), Some(driver.to_string()));
    assert!(publisher.needs_resume());

    drop(publisher);
    let served = broker.every_connection_ended().await;
    assert_eq!(served.took, bodies(&[b"first", b"second"]));
}

#[nervix_primitives::test]
async fn a_lost_connection_keeps_a_mandatory_return_out_of_the_lost_messages() {
    let resolver = LiteralAddressResolver::load().await;
    let script = Script {
        unrouted_key: Some("order.unrouted"),
        ..Script::qos(Step::HangUp)
    };
    let broker = StandInBroker::start(vec![script]).await;
    let mut publisher = verified_publisher(&broker, &resolver, exchange(), Vec::new()).await;

    let written = publisher
        .publish(vec![
            routed(0, "order.created", b"first"),
            routed(1, "order.unrouted", b"second"),
            routed(2, "order.created", b"third"),
        ])
        .await;

    let parts = written.into_parts();
    assert!(parts.delivered.is_empty());
    let lost: Vec<usize> = parts.lost_in_flight.iter().map(|id| id.index()).collect();
    assert_eq!(lost, vec![0, 2]);
    let [rejected] = parts.rejected.as_slice() else {
        panic!("the broker returned exactly one message");
    };
    assert_eq!(rejected.id.index(), 1);
    assert_eq!(rejected.error.external_code, ExternalErrorCode::new("312"));
    assert!(parts.infrastructure_error.is_some());
}
