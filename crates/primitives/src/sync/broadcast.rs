//! A broadcast channel for a Shuttle build: Tokio's semantics, with every operation a point Shuttle
//! can schedule around.
//!
//! Every receiver reads each value sent after it subscribed, in order. The channel keeps a bounded
//! number of values, and a receiver that falls further behind is told how many it missed and goes on
//! with the oldest value kept. Subscribing is the registration a lost value hides behind: an owner
//! that reads some state and only then subscribes never sees a value sent in between. The channel of
//! Shuttle's own Tokio only type-checks, so this one stands in for it, with the operations Nervix
//! uses: any other fails to compile.
//!
//! The channel takes a scheduling point immediately before each send, each subscription and each
//! look for a value. A receiver waits on this crate's `Notify`, which it registers with before it
//! looks, so a value sent after the look wakes it.
//!
//! Dropping an endpoint is not a scheduling point, because a drop can run while Shuttle ends an
//! execution. The last sender's drop closes the channel and wakes every waiting receiver, and a
//! value leaves the channel once every receiver it was sent to has read it or is gone, as in Tokio.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "broadcast backend implementation is a primitive mechanism rather than graph \
                  policy"
    )
)]

use std::{
    collections::VecDeque,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use meticulous::{OptionExt as _, ResultExt as _};
pub use shuttle_tokio::sync::broadcast::error;

use super::notify::Notify;
use crate::scheduling;

const COUNTS_ENDPOINTS: &str = "a model holds far fewer than usize::MAX endpoints of a channel";
const COUNTS_VALUES: &str = "a model sends far fewer than u64::MAX values";
const COUNTED_AT_SEND: &str =
    "each value counts every receiver it was sent to until that receiver reads it or is dropped";

/// The sending half of a broadcast channel.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

/// The receiving half of a broadcast channel.
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    /// The position of the next value this receiver reads.
    next: u64,
}

struct Shared<T> {
    // A real lock, as in `Notify`: no scheduling point is taken while it is held, so it is never
    // contended, and a drop can take it. Values are cloned and dropped outside it, because a value
    // may take scheduling points of its own.
    log: Mutex<Log<T>>,
    /// Wakes receivers waiting for a value or for the channel to close.
    changed: Notify,
}

/// The values the channel keeps, and the endpoints that send and read them.
struct Log<T> {
    capacity: usize,
    /// The kept values, oldest first, up to the position before `next`.
    kept: VecDeque<Kept<T>>,
    /// The position the next value takes.
    next: u64,
    receivers: usize,
    senders: usize,
}

struct Kept<T> {
    value: Arc<T>,
    /// Receivers the value was sent to that have neither read it nor gone. A receiver reads in
    /// order, so the values no receiver waits for any more are always the oldest.
    unread: usize,
}

/// A channel that keeps up to `capacity` values, rounded up to a power of two as Tokio rounds it.
///
/// # Panics
///
/// When `capacity` is zero or larger than `usize::MAX / 2`, as Tokio's does.
pub fn channel<T: Clone>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "broadcast channel capacity cannot be zero");
    assert!(
        capacity <= usize::MAX >> 1,
        "broadcast channel capacity exceeded `usize::MAX / 2`"
    );
    let shared = Arc::new(Shared {
        log: Mutex::new(Log {
            capacity: capacity.next_power_of_two(),
            kept: VecDeque::new(),
            next: 0,
            receivers: 1,
            senders: 1,
        }),
        changed: Notify::new(),
    });
    let sender = Sender {
        shared: Arc::clone(&shared),
    };
    let receiver = Receiver { shared, next: 0 };
    (sender, receiver)
}

impl<T> Shared<T> {
    fn log(&self) -> MutexGuard<'_, Log<T>> {
        match self.log.lock() {
            Ok(log) => log,
            // Nothing that can panic runs while the lock is held, so the log stays whole.
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// The value at `next`, which the receiver at that position has then read.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's receive \
                      contract"
        )
    )]
    fn read(&self, next: &mut u64) -> Result<Arc<T>, error::TryRecvError> {
        scheduling::point();
        self.log().read(next)
    }
}

impl<T> Log<T> {
    /// The position of the oldest value kept, or of the next value when none is.
    fn oldest(&self) -> u64 {
        let kept = u64::try_from(self.kept.len()).assured("a pointer has at most 64 bits");
        self.next
            .checked_sub(kept)
            .assured("the log keeps only values it has numbered")
    }

    /// Append `value` for every receiver, and return the value the log no longer has room for.
    fn append(&mut self, value: T) -> Option<Kept<T>> {
        let displaced = if self.kept.len() == self.capacity {
            self.kept.pop_front()
        } else {
            None
        };
        self.kept.push_back(Kept {
            value: Arc::new(value),
            unread: self.receivers,
        });
        self.next = self.next.checked_add(1).assured(COUNTS_VALUES);
        displaced
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's receive \
                      contract"
        )
    )]
    fn read(&mut self, next: &mut u64) -> Result<Arc<T>, error::TryRecvError> {
        let oldest = self.oldest();
        if *next < oldest {
            let missed = oldest
                .checked_sub(*next)
                .verified("the branch above compared the two positions");
            *next = oldest;
            return Err(error::TryRecvError::Lagged(missed));
        }
        if *next == self.next {
            if self.senders == 0 {
                return Err(error::TryRecvError::Closed);
            }
            return Err(error::TryRecvError::Empty);
        }
        let index = next
            .checked_sub(oldest)
            .verified("the branch above returned for a position before the oldest value");
        let index = usize::try_from(index).assured("the index is below the number of kept values");
        let read = self
            .kept
            .get_mut(index)
            .assured("the position lies between the oldest value and the next one");
        read.unread = read.unread.checked_sub(1).assured(COUNTED_AT_SEND);
        let value = Arc::clone(&read.value);
        *next = next.checked_add(1).assured(COUNTS_VALUES);
        // The reader holds on to the value, so taking it out of the log drops none here.
        self.release_read();
        Ok(value)
    }

    /// Forget the receiver at `next`, and return the values only it had not read.
    fn leave(&mut self, next: u64) -> Vec<Kept<T>> {
        self.receivers = self
            .receivers
            .checked_sub(1)
            .assured("each receiver is counted from its creation to its drop");
        let unread_from = next.max(self.oldest());
        let unread = self
            .next
            .checked_sub(unread_from)
            .assured("a receiver never reads past the values sent");
        let unread =
            usize::try_from(unread).assured("a receiver has at most every kept value to read");
        for kept in self.kept.iter_mut().rev().take(unread) {
            kept.unread = kept.unread.checked_sub(1).assured(COUNTED_AT_SEND);
        }
        self.release_read()
    }

    /// Take out the oldest values no receiver waits for any more.
    fn release_read(&mut self) -> Vec<Kept<T>> {
        let mut released = Vec::new();
        while let Some(kept) = self.kept.pop_front_if(|kept| kept.unread == 0) {
            released.push(kept);
        }
        released
    }
}

impl<T> Sender<T> {
    /// Send `value` to every receiver, and return how many there are. Fails, returning the value,
    /// when there is none.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's send contract"
        )
    )]
    pub fn send(&self, value: T) -> Result<usize, error::SendError<T>> {
        scheduling::point();
        let (receivers, displaced) = {
            let mut log = self.shared.log();
            if log.receivers == 0 {
                return Err(error::SendError(value));
            }
            let displaced = log.append(value);
            (log.receivers, displaced)
        };
        drop(displaced);
        self.shared.changed.notify_waiters();
        Ok(receivers)
    }

    /// A receiver of every value sent from now on.
    pub fn subscribe(&self) -> Receiver<T> {
        scheduling::point();
        let next = {
            let mut log = self.shared.log();
            log.receivers = log.receivers.checked_add(1).assured(COUNTS_ENDPOINTS);
            log.next
        };
        Receiver {
            shared: Arc::clone(&self.shared),
            next,
        }
    }
}

impl<T: Clone> Receiver<T> {
    /// Wait for the next value. Fails when this receiver missed values, and once every sender was
    /// dropped and it has read every value kept.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's receive \
                      contract"
        )
    )]
    pub async fn recv(&mut self) -> Result<T, error::RecvError> {
        loop {
            let changed = self.shared.changed.notified();
            match self.shared.read(&mut self.next) {
                Ok(value) => return Ok(T::clone(&value)),
                Err(error::TryRecvError::Lagged(missed)) => {
                    return Err(error::RecvError::Lagged(missed));
                }
                Err(error::TryRecvError::Closed) => return Err(error::RecvError::Closed),
                Err(error::TryRecvError::Empty) => {}
            }
            changed.await;
        }
    }

    /// The next value, if one is there.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's receive \
                      contract"
        )
    )]
    pub fn try_recv(&mut self) -> Result<T, error::TryRecvError> {
        let value = self.shared.read(&mut self.next)?;
        Ok(T::clone(&value))
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        {
            let mut log = self.shared.log();
            log.senders = log.senders.checked_add(1).assured(COUNTS_ENDPOINTS);
        }
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let closed = {
            let mut log = self.shared.log();
            log.senders = log
                .senders
                .checked_sub(1)
                .assured("each sender is counted from its creation to its drop");
            log.senders == 0
        };
        if closed {
            self.shared.changed.notify_waiters_from_drop();
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let released = self.shared.log().leave(self.next);
        drop(released);
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("broadcast::Sender")
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("broadcast::Receiver")
    }
}
