//! The contract of the broadcast channel, which every mode's backend keeps: which values a receiver
//! reads, what it hears when it fell behind, when a wait completes, and what dropping an endpoint
//! does.
//!
//! The ordinary build runs these scripts against Tokio's channel and the Shuttle build against this
//! crate's, so a difference between the two fails here.

use std::{fmt::Debug, pin::pin};

use meticulous::ResultExt as _;

use super::notification::{poll_once, ready};
use crate::sync::{
    StdArc,
    broadcast::{
        self,
        error::{RecvError, SendError, TryRecvError},
    },
};

/// Sends `value`, and returns how many receivers the send says it reached.
fn receivers_reached<T: Debug>(sender: &broadcast::Sender<T>, value: T) -> usize {
    sender.send(value).assured("the channel has a receiver")
}

/// Every receiver reads each value sent after it subscribed, in order, and a send reports how many
/// receivers it reached.
pub(super) fn every_receiver_reads_what_was_sent_after_it_subscribed() {
    let (sender, mut first) = broadcast::channel(4);
    assert_eq!(receivers_reached(&sender, 1_u8), 1);
    let mut second = sender.subscribe();
    assert_eq!(receivers_reached(&sender, 2), 2);
    assert_eq!(first.try_recv(), Ok(1));
    assert_eq!(first.try_recv(), Ok(2));
    assert_eq!(first.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(second.try_recv(), Ok(2));
    assert_eq!(second.try_recv(), Err(TryRecvError::Empty));
}

/// Sending without receivers fails, returning the value, and a later subscriber never reads it.
pub(super) fn sending_without_receivers_fails_and_returns_the_value() {
    let (sender, receiver) = broadcast::channel(4);
    drop(receiver);
    let failed = sender.send(1_u8);
    assert!(matches!(failed, Err(SendError(1))));
    let mut later = sender.subscribe();
    assert_eq!(receivers_reached(&sender, 2), 1);
    assert_eq!(later.try_recv(), Ok(2));
}

/// A receiver that falls behind hears how many values it missed and goes on with the oldest value
/// kept. A capacity of three keeps four values, because Tokio rounds it up to a power of two.
pub(super) fn a_receiver_that_falls_behind_hears_how_many_values_it_missed() {
    let (sender, mut behind) = broadcast::channel(3);
    let mut waiting = sender.subscribe();
    for value in 0_u8..6 {
        assert_eq!(receivers_reached(&sender, value), 2);
    }
    assert_eq!(behind.try_recv(), Err(TryRecvError::Lagged(2)));
    assert_eq!(behind.try_recv(), Ok(2));
    {
        let mut missed = pin!(waiting.recv());
        assert_eq!(
            ready(poll_once(missed.as_mut()), "missed values end the wait"),
            Err(RecvError::Lagged(2))
        );
    }
    let mut next = pin!(waiting.recv());
    assert_eq!(
        ready(poll_once(next.as_mut()), "the oldest value kept is there"),
        Ok(2)
    );
}

/// A wait completes at once for a value the receiver has not read, and otherwise with the next send.
/// A wait that is given up takes no value with it.
pub(super) fn a_wait_completes_for_an_unread_or_a_later_value() {
    let (sender, mut receiver) = broadcast::channel(4);
    assert_eq!(receivers_reached(&sender, 1_u8), 1);
    {
        let mut unread = pin!(receiver.recv());
        assert_eq!(
            ready(poll_once(unread.as_mut()), "an unread value is there"),
            Ok(1)
        );
    }
    {
        let mut given_up = pin!(receiver.recv());
        assert!(poll_once(given_up.as_mut()).is_pending());
        assert_eq!(receivers_reached(&sender, 2), 1);
    }
    {
        let mut again = pin!(receiver.recv());
        assert_eq!(
            ready(poll_once(again.as_mut()), "the given up wait took nothing"),
            Ok(2)
        );
    }
    let mut later = pin!(receiver.recv());
    assert!(poll_once(later.as_mut()).is_pending());
    assert_eq!(receivers_reached(&sender, 3), 1);
    assert_eq!(
        ready(poll_once(later.as_mut()), "the send ends the wait"),
        Ok(3)
    );
}

/// Once every sender is dropped, a receiver still reads the values kept for it and then hears that
/// the channel is closed.
pub(super) fn a_closed_channel_delivers_what_it_keeps_and_then_ends() {
    let (sender, mut receiver) = broadcast::channel(4);
    assert_eq!(receivers_reached(&sender, 1_u8), 1);
    drop(sender);
    {
        let mut kept = pin!(receiver.recv());
        assert_eq!(
            ready(poll_once(kept.as_mut()), "the kept value is there"),
            Ok(1)
        );
    }
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
    let mut closed = pin!(receiver.recv());
    assert_eq!(
        ready(poll_once(closed.as_mut()), "a closed channel ends the wait"),
        Err(RecvError::Closed)
    );
}

/// A pending wait ends when the last sender is dropped, and not before.
pub(super) fn dropping_the_last_sender_ends_a_pending_wait() {
    let (sender, mut receiver) = broadcast::channel::<u8>(4);
    let clone = sender.clone();
    let mut waiting = pin!(receiver.recv());
    assert!(poll_once(waiting.as_mut()).is_pending());
    drop(sender);
    assert!(poll_once(waiting.as_mut()).is_pending());
    drop(clone);
    assert_eq!(
        ready(
            poll_once(waiting.as_mut()),
            "the last sender's drop ends the wait"
        ),
        Err(RecvError::Closed)
    );
}

/// The channel holds a value only until every receiver it was sent to has read it or is gone.
pub(super) fn a_value_leaves_the_channel_with_its_last_reader() {
    let (sender, mut reads) = broadcast::channel(4);
    let leaves = sender.subscribe();
    let value = StdArc::new(1_u8);
    assert_eq!(receivers_reached(&sender, StdArc::clone(&value)), 2);
    assert_eq!(receivers_reached(&sender, StdArc::clone(&value)), 2);
    assert_eq!(StdArc::strong_count(&value), 3);
    let read = reads.try_recv().assured("the value was sent");
    assert_eq!(StdArc::strong_count(&value), 4);
    drop(read);
    assert_eq!(StdArc::strong_count(&value), 3);
    drop(leaves);
    assert_eq!(StdArc::strong_count(&value), 2);
    let late = sender.subscribe();
    drop(late);
    assert_eq!(StdArc::strong_count(&value), 2);
    drop(reads);
    assert_eq!(StdArc::strong_count(&value), 1);
}

/// The endpoints can be debugged, and read the same in every mode.
pub(super) fn the_endpoints_read_alike() {
    let (sender, receiver) = broadcast::channel::<u8>(1);
    assert_eq!(format!("{sender:?}"), "broadcast::Sender");
    assert_eq!(format!("{receiver:?}"), "broadcast::Receiver");
}

/// Every script of this contract, in one run.
pub(super) fn keeps_the_channel_contract() {
    every_receiver_reads_what_was_sent_after_it_subscribed();
    sending_without_receivers_fails_and_returns_the_value();
    a_receiver_that_falls_behind_hears_how_many_values_it_missed();
    a_wait_completes_for_an_unread_or_a_later_value();
    a_closed_channel_delivers_what_it_keeps_and_then_ends();
    dropping_the_last_sender_ends_a_pending_wait();
    a_value_leaves_the_channel_with_its_last_reader();
    the_endpoints_read_alike();
}
