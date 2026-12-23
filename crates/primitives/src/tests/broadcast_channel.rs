//! The contract of the broadcast channel, which every mode's backend keeps: which values a receiver
//! takes, what it learns when it falls behind, and what dropping an endpoint does.
//!
//! The ordinary build runs these scripts against Tokio's channel and the Shuttle build against this
//! crate's, so a difference between the two fails here. Every capacity is a power of two, because
//! both backends round it up to one.

use std::{
    pin::pin,
    sync::Arc,
    task::{Context, Waker},
};

use meticulous::ResultExt as _;

use super::notification::{WakeCount, poll_once, ready};
use crate::sync::broadcast::{self, error::RecvError};

const SENT: &str = "the channel holds a value for this receiver";
const RECEIVED: &str = "this script keeps a receiver";

/// What `receiver` finds without waiting.
fn next<T: Clone>(receiver: &mut broadcast::Receiver<T>) -> Result<T, RecvError> {
    ready(poll_once(pin!(receiver.recv())), SENT)
}

/// Every receiver takes each value sent after it subscribed, in the order the values were sent, and
/// a send counts the receivers it reaches.
pub(super) fn a_receiver_takes_every_value_sent_after_it_subscribed() {
    let (sender, mut first) = broadcast::channel(4);
    assert_eq!(sender.send(1_u8).assured(RECEIVED), 1);
    let mut second = sender.subscribe();
    assert_eq!(sender.send(2).assured(RECEIVED), 2);
    assert_eq!(sender.send(3).assured(RECEIVED), 2);
    for value in [1, 2, 3] {
        assert_eq!(next(&mut first), Ok(value));
    }
    for value in [2, 3] {
        assert_eq!(next(&mut second), Ok(value));
    }
    assert!(poll_once(pin!(first.recv())).is_pending());
    assert!(poll_once(pin!(second.recv())).is_pending());
}

/// A send wakes a waiting receiver, and a wait that is dropped takes nothing.
pub(super) fn a_send_wakes_a_waiting_receiver() {
    let (sender, mut receiver) = broadcast::channel(1);
    assert!(poll_once(pin!(receiver.recv())).is_pending());
    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(Arc::clone(&wakes));
    {
        let mut waiting = pin!(receiver.recv());
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(wakes.count(), 0);
        sender.send(1_u8).assured(RECEIVED);
        assert_eq!(wakes.count(), 1);
    }
    assert_eq!(next(&mut receiver), Ok(1));
}

/// Once the channel is full, its oldest value makes room for the next one. A receiver that had not
/// taken it learns once how many values it missed, and goes on with the oldest value left.
pub(super) fn a_receiver_that_fell_behind_learns_how_many_values_it_missed() {
    let (sender, mut slow) = broadcast::channel(2);
    let mut quick = sender.subscribe();
    for value in 1..=5_u8 {
        sender.send(value).assured(RECEIVED);
        assert_eq!(next(&mut quick), Ok(value));
    }
    assert_eq!(next(&mut slow), Err(RecvError::Lagged(3)));
    assert_eq!(next(&mut slow), Ok(4));
    assert_eq!(next(&mut slow), Ok(5));
    assert!(poll_once(pin!(slow.recv())).is_pending());
}

/// A value nobody receives returns to its sender, and a later subscriber does not see it.
pub(super) fn a_value_without_a_receiver_returns_to_its_sender() {
    let (sender, receiver) = broadcast::channel(2);
    drop(receiver);
    assert!(matches!(
        sender.send(1_u8),
        Err(broadcast::error::SendError(1))
    ));
    let mut later = sender.subscribe();
    assert_eq!(sender.send(2).assured(RECEIVED), 1);
    assert_eq!(next(&mut later), Ok(2));
}

/// The channel closes with its last sender. That wakes a waiting receiver, and a receiver takes the
/// values it has left before it learns of the end.
pub(super) fn the_channel_closes_with_its_last_sender() {
    let (sender, mut waiting) = broadcast::channel(2);
    let other = sender.clone();
    drop(sender);
    let mut late = other.subscribe();
    other.send(1_u8).assured(RECEIVED);
    assert_eq!(next(&mut waiting), Ok(1));
    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(Arc::clone(&wakes));
    {
        let mut end = pin!(waiting.recv());
        assert!(
            end.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(other);
        assert_eq!(wakes.count(), 1);
        assert_eq!(ready(poll_once(end.as_mut()), SENT), Err(RecvError::Closed));
    }
    assert_eq!(next(&mut late), Ok(1));
    assert_eq!(next(&mut late), Err(RecvError::Closed));
    assert_eq!(next(&mut late), Err(RecvError::Closed));
}

/// The channel drops a value once every receiver has taken it or is gone.
pub(super) fn the_channel_keeps_a_value_only_for_receivers_that_wait_for_it() {
    let value = Arc::new(());
    let (sender, mut first) = broadcast::channel(4);
    let mut second = sender.subscribe();
    let third = sender.subscribe();
    sender.send(Arc::clone(&value)).assured(RECEIVED);
    sender.send(Arc::clone(&value)).assured(RECEIVED);
    assert_eq!(Arc::strong_count(&value), 3);
    drop(third);
    assert_eq!(Arc::strong_count(&value), 3);
    for receiver in [&mut first, &mut second] {
        assert!(next(receiver).is_ok());
    }
    assert_eq!(Arc::strong_count(&value), 2);
    assert!(next(&mut first).is_ok());
    drop(second);
    assert_eq!(Arc::strong_count(&value), 1);

    // A receiver that fell behind lets go of what the channel still holds, too.
    let (sender, behind) = broadcast::channel(1);
    sender.send(Arc::clone(&value)).assured(RECEIVED);
    sender.send(Arc::clone(&value)).assured(RECEIVED);
    assert_eq!(Arc::strong_count(&value), 2);
    drop(behind);
    assert_eq!(Arc::strong_count(&value), 1);
}

/// Run every script of the contract.
pub(super) fn keeps_the_channel_contract() {
    a_receiver_takes_every_value_sent_after_it_subscribed();
    a_send_wakes_a_waiting_receiver();
    a_receiver_that_fell_behind_learns_how_many_values_it_missed();
    a_value_without_a_receiver_returns_to_its_sender();
    the_channel_closes_with_its_last_sender();
    the_channel_keeps_a_value_only_for_receivers_that_wait_for_it();
}
