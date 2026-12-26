//! Checks of the events a Redis emitter reports beside the outcome of each record.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** Event observations and delivery outcomes through the production Redis emitter.
//! - **Depends on.** The connector contract, the counting RESP peer, and the scripted emitter host
//!   and its pool waits.
//! - **Must not know.** The server's metrics, graph, retries or acknowledgement maps.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    EmitterConnector as _, EmitterRecord, EmitterRecordId, UndeclaredConnectorEvent,
};
use nervix_connector_fake::{FakeEmitterHost, FakePooledClientWaits};
use nervix_models::{
    ConnectorEvent, EmitterEntityCapabilities, ExternalErrorCode, MessageErrorOperation,
    RejectedErrorClass, Timestamp,
};
use nervix_test_environment::counting_redis::CountingRedis;

use super::{test_fixture::Fixture, *};

/// The lease a host takes for one emitter on a command pool it opened against the fixture peer.
async fn lease(fixture: &Fixture, redis: &CountingRedis) -> PooledClientLease<RedisCommandPool> {
    let pool = RedisCommandPool::open(
        &[ClientConfigEntry {
            key: "addr".into(),
            value: redis.url(),
        }],
        ClientPoolBounds::new(1, std::num::NonZeroU32::MIN)
            .assured("both fixture pool bounds are one"),
        &fixture.pooled_client_host(),
    )
    .await
    .assured("the fixture peer accepts the configured local command connection");
    PooledClientLease::new(Arc::new(pool), FakePooledClientWaits::default(), ())
}

fn config() -> RedisPubSubEmitterConfig {
    RedisPubSubEmitterConfig {
        channel: RedisChannelName::parse("declared_events")
            .assured("the fixed fixture channel name is valid"),
    }
}

fn record(index: usize) -> EmitterRecord {
    EmitterRecord::new(
        EmitterRecordId::new(index),
        None,
        b"event".to_vec(),
        Vec::new(),
        Timestamp::from_unix_nanos(0),
    )
}

#[nervix_primitives::test]
async fn successful_publish_counts_only_zero_receivers_and_keeps_every_record_delivered() {
    let fixture = Fixture::start().await;
    for (response, expected) in [(b":0\r\n".as_slice(), 2), (b":1\r\n".as_slice(), 0)] {
        let redis = CountingRedis::start_with_publish_response(response).await;
        let host = FakeEmitterHost::declaring(
            EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events,
        );
        let mut emitter =
            RedisPubSubEmitter::open(config(), host.leasing(lease(&fixture, &redis).await))
                .await
                .assured("the fixture host declares the event this emitter resolves");
        assert_eq!(
            host.observations().events[&ConnectorEvent::PublishedWithoutSubscribers],
            0
        );
        let result = emitter
            .publish(vec![record(0), record(1)])
            .await
            .into_parts();
        assert_eq!(
            result.delivered,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
        );
        assert!(result.rejected.is_empty());
        assert!(result.infrastructure_error.is_none());
        assert_eq!(
            host.observations().events[&ConnectorEvent::PublishedWithoutSubscribers],
            expected
        );
    }
}

#[nervix_primitives::test]
async fn a_transient_publish_failure_keeps_earlier_deliveries_and_leaves_later_records_pending() {
    let fixture = Fixture::start().await;
    let redis =
        CountingRedis::start_with_publish_sequence(&[b":1\r\n", b"-ERR unavailable\r\n"]).await;
    let host =
        FakeEmitterHost::declaring(EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events);
    let mut emitter =
        RedisPubSubEmitter::open(config(), host.leasing(lease(&fixture, &redis).await))
            .await
            .assured("the fixture host declares the event this emitter resolves");
    let result = emitter
        .publish(vec![record(0), record(1), record(2)])
        .await
        .into_parts();
    assert_eq!(result.delivered, [EmitterRecordId::new(0)]);
    assert!(result.rejected.is_empty());
    let failure = result
        .infrastructure_error
        .assured("the second publish received a transient Redis failure");
    assert_eq!(
        *failure.current_context(),
        EmitterWriteError::Publish {
            connector: ConnectorKind::Redis.keyword(),
        }
    );
    assert_eq!(
        host.observations().events[&ConnectorEvent::PublishedWithoutSubscribers],
        0
    );
}

#[nervix_primitives::test]
async fn a_size_refusal_keeps_earlier_deliveries_and_rejects_only_the_oversized_record() {
    let fixture = Fixture::start().await;
    let redis = CountingRedis::start_with_publish_sequence(&[
        b":1\r\n",
        b"-ERR Protocol error: invalid bulk length\r\n",
    ])
    .await;
    let host =
        FakeEmitterHost::declaring(EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events);
    let mut emitter =
        RedisPubSubEmitter::open(config(), host.leasing(lease(&fixture, &redis).await))
            .await
            .assured("the fixture host declares the event this emitter resolves");
    let result = emitter
        .publish(vec![record(0), record(1)])
        .await
        .into_parts();

    assert_eq!(result.delivered, [EmitterRecordId::new(0)]);
    assert!(result.infrastructure_error.is_none());
    let [rejected] = result.rejected.as_slice() else {
        panic!("the destination limit rejects exactly one record");
    };
    assert_eq!(rejected.id, EmitterRecordId::new(1));
    assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
    assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
    assert_eq!(
        rejected
            .error
            .external_code
            .as_ref()
            .map(ExternalErrorCode::as_str),
        Some("ERR")
    );
    assert!(rejected.error.message.contains("invalid bulk length"));
}

#[nervix_primitives::test]
async fn a_publish_permission_refusal_keeps_its_typed_cause_and_external_code() {
    let fixture = Fixture::start().await;
    let redis =
        CountingRedis::start_with_publish_response(b"-NOPERM publish is forbidden\r\n").await;
    let host =
        FakeEmitterHost::declaring(EmitterEntityCapabilities::of(RedisPubSubEmitter::KIND).events);
    let mut emitter =
        RedisPubSubEmitter::open(config(), host.leasing(lease(&fixture, &redis).await))
            .await
            .assured("the fixture host declares the event this emitter resolves");
    let result = emitter.publish(vec![record(0)]).await.into_parts();

    assert!(result.delivered.is_empty());
    assert!(result.rejected.is_empty());
    let failure = result
        .infrastructure_error
        .assured("denied permission makes this emitter misconfigured");
    assert_eq!(
        *failure.current_context(),
        EmitterWriteError::Misconfigured {
            connector: ConnectorKind::Redis.keyword(),
        }
    );
    let cause = failure
        .downcast_ref::<RedisError>()
        .assured("publishing keeps the server refusal as a typed Redis error");
    assert_eq!(cause.code(), Some("NOPERM"));
    let code = failure
        .downcast_ref::<ExternalErrorCode>()
        .assured("the host reads the server's original code from the report");
    assert_eq!(code.as_str(), "NOPERM");
    let shown = failure
        .downcast_ref::<String>()
        .assured("the host can display the server's answer");
    assert!(shown.contains("publish is forbidden"));
}

#[nervix_primitives::test]
async fn a_host_refuses_an_undeclared_event_during_emitter_construction() {
    let fixture = Fixture::start().await;
    let redis = CountingRedis::start().await;
    let host = FakeEmitterHost::default();
    let opened =
        RedisPubSubEmitter::open(config(), host.leasing(lease(&fixture, &redis).await)).await;
    let Err(error) = opened else {
        panic!("a host declaring no events cannot construct this emitter");
    };
    let cause = error
        .frames()
        .find_map(|frame| frame.downcast_ref::<UndeclaredConnectorEvent>())
        .assured("the refused construction retains its typed event cause");
    assert_eq!(cause.event, ConnectorEvent::PublishedWithoutSubscribers);
    assert!(host.observations().events.is_empty());
}
