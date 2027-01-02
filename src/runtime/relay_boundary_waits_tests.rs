//! Which senders of a relay on this node count as waiting, and until when.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a sender counts as waiting while another batch is in its way, while the relay is
//!   held and while a reader has no node, that it counts once and no longer once it got in, gave up
//!   or was refused, and that a send without a wait counts as free.
//! - **Depends on.** The relay boundary harness and the relay's wait series.
//! - **Must not know.** Production control-plane orchestration or external connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::poll;
use nervix_interconnect::RoutedSessions;

use super::{
    tests::fixtures::{RelayUnderTest, routed_to},
    *,
};
use crate::metrics::CountedSends;

impl RelayUnderTest {
    /// An unparametrized relay with one place on the node that owns it, as a running relay is.
    fn owned() -> (Self, RelayUnitOwner) {
        let relay = Self::with_places(NonZeroUsize::MIN);
        let owner = relay
            .runtime
            .own_relay_unit(&relay.domain, &relay.relay, Unit::SINGLE, &relay.services)
            .expect("an unparametrized relay is one unit");
        (relay, owner)
    }

    /// How the senders of an unparametrized relay were counted so far.
    pub(super) fn counted(&self) -> CountedSends {
        let unit = self
            .services
            .unit(Unit::SINGLE)
            .expect("an unparametrized relay is one unit");
        self.runtime
            .relay_unit_waits(&self.domain, &self.relay, unit)
            .counted()
    }
}

fn counts(waiting: u64, free: u64, waited: u64) -> CountedSends {
    CountedSends {
        waiting,
        free,
        waited,
    }
}

fn batch(value: i64) -> RelayRecordBatch {
    valued_batch(None, value, AckSet::empty())
}

#[nervix_primitives::test]
async fn a_sender_waits_from_its_first_wait_until_the_relay_takes_its_batch() {
    let (relay, _owner) = RelayUnderTest::owned();
    let mut reader = relay.reader("reader", AckMode::Attached);
    relay
        .send(&batch(1))
        .await
        .expect("the relay has a free place");
    assert_eq!(relay.counted(), counts(0, 1, 0));

    let (second, third) = (batch(2), batch(3));
    let mut second = Box::pin(relay.send(&second));
    let mut third = Box::pin(relay.send(&third));
    assert!(poll!(second.as_mut()).is_pending());
    assert!(poll!(third.as_mut()).is_pending());
    assert_eq!(relay.counted(), counts(2, 1, 0));
    assert!(poll!(second.as_mut()).is_pending());
    assert_eq!(
        relay.counted(),
        counts(2, 1, 0),
        "a sender that looks again still waits once"
    );

    assert!(matches!(reader.try_recv(), RelayTryRecv::Batch(_)));
    second.await.expect("the reader made room");
    assert_eq!(relay.counted(), counts(1, 1, 1));
    assert!(matches!(reader.try_recv(), RelayTryRecv::Batch(_)));
    third.await.expect("the reader made room");
    assert_eq!(relay.counted(), counts(0, 1, 2));
}

#[nervix_primitives::test]
async fn a_sender_that_gives_up_or_is_refused_waits_no_longer() {
    let (relay, _owner) = RelayUnderTest::owned();
    let _reader = relay.reader("reader", AckMode::Attached);
    relay
        .send(&batch(1))
        .await
        .expect("the relay has a free place");

    let (gives_up, refused) = (batch(2), batch(3));
    let mut gives_up = Box::pin(relay.send(&gives_up));
    let mut refused = Box::pin(relay.send(&refused));
    assert!(poll!(gives_up.as_mut()).is_pending());
    assert!(poll!(refused.as_mut()).is_pending());
    drop(gives_up);
    assert_eq!(relay.counted(), counts(1, 1, 1));

    relay.services.stop_taking();
    assert!(refused.await.is_err(), "the relay takes nothing more");
    assert_eq!(relay.counted(), counts(0, 1, 2));
}

#[nervix_primitives::test]
async fn a_sender_waits_while_a_change_holds_the_relay() {
    let (relay, _owner) = RelayUnderTest::owned();
    let _reader = relay.reader("reader", AckMode::Attached);
    let hold = relay.held(RelayHold::Entries).await;
    let held = batch(1);
    let mut held = Box::pin(relay.send(&held));
    assert!(poll!(held.as_mut()).is_pending());
    assert_eq!(relay.counted(), counts(1, 0, 0));

    drop(hold);
    held.await.expect("the relay is held no longer");
    assert_eq!(relay.counted(), counts(0, 0, 1));
}

#[nervix_primitives::test]
async fn a_sender_waits_while_a_reader_has_no_node() {
    let (relay, _owner) = RelayUnderTest::owned();
    let mut unplaced = RemoteRuntimeConsumers::default();
    unplaced.add(
        None,
        &test_reader("billing"),
        AckMode::Attached,
        ReadUnits::Every,
    );
    let replace_readers = async |readers: &RemoteRuntimeConsumers| {
        relay
            .services
            .replace_remote_runtime_consumers(
                &relay.domain,
                &relay.relay,
                readers,
                RouteChange::Planned,
            )
            .await;
    };
    replace_readers(&unplaced).await;
    let unread = batch(1);
    let mut unread = Box::pin(relay.send(&unread));
    assert!(poll!(unread.as_mut()).is_pending());
    assert_eq!(relay.counted(), counts(1, 0, 0));

    let _reader = relay.reader("billing", AckMode::Attached);
    replace_readers(&RemoteRuntimeConsumers::default()).await;
    unread.await.expect("the reader runs on this node now");
    assert_eq!(relay.counted(), counts(0, 0, 1));
}

/// A batch the relay's owner on another node routed here has its place there, and its sender was
/// counted there.
#[nervix_primitives::test]
async fn a_batch_routed_to_a_reader_here_counts_no_sender() {
    let relay = RelayUnderTest::with_places(NonZeroUsize::MIN);
    let mut reader = relay.reader("reader", AckMode::Attached);
    let readers = [routed_to("reader", AckMode::Attached)];
    let (first, second) = (batch(1), batch(2));
    relay
        .route_with_sessions(&first, &readers, RoutedSessions::Served)
        .await
        .expect("the reader has a free place");
    let mut second = Box::pin(relay.route(&second, &readers));
    assert!(poll!(second.as_mut()).is_pending());
    assert!(matches!(reader.try_recv(), RelayTryRecv::Batch(_)));
    second.await.expect("the reader made room");
    assert_eq!(relay.counted(), CountedSends::default());
}
