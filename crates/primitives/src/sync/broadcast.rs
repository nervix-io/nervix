//! A broadcast channel for a Shuttle build: Tokio's semantics, with every registration, every send
//! and every read of the sent values a point Shuttle can schedule around.
//!
//! Each receiver takes every value sent after it subscribed, in the order the values were sent. A
//! send never waits: once the channel holds as many values as it has places, the oldest makes room
//! for the next one, and a receiver that had not taken it learns how many values it missed.
//! Subscribing is the registration a lost value hides behind: an owner that reads some state and
//! only then subscribes never learns of a value sent in between. Shuttle's Tokio only names this
//! channel, and every use of its endpoints panics.
//!
//! The values and the endpoint counts are kept under a real lock. The channel takes a scheduling
//! point immediately before each subscription and each send, and a receiver waits on this crate's
//! `Notify`, whose registrations and notifications are scheduling points too. A receiver registers
//! before it reads the values, as in Tokio, so no send falls between the two unseen.
//!
//! Dropping an endpoint is not a scheduling point, because a drop can run while Shuttle ends an
//! execution. The last sender's drop still closes the channel and wakes every waiting receiver,
//! which takes the values it has left first, as in Tokio.
//!
//! The channel has the operations Nervix uses. Tokio's others are absent, so a Shuttle build that
//! needs one fails to compile.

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

use super::notify::Notify;
use crate::scheduling;

/// The sending half of a broadcast channel.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

/// The receiving half of a broadcast channel.
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
    /// The position of the next value this receiver takes.
    next: usize,
}

pub mod error {
    //! Why a broadcast channel could not send or receive.

    pub use shuttle_tokio::sync::broadcast::error::{RecvError, SendError};
}

struct Shared<T> {
    // A real lock: no scheduling point is taken while it is held, so it is never contended.
    log: Mutex<Log<T>>,
    /// Wakes receivers waiting for the next value or for the channel to close.
    sent: Notify,
}

/// The values sent and not yet taken by every receiver they were sent to, oldest first.
struct Log<T> {
    held: VecDeque<Held<T>>,
    /// The position of the next value to be sent. Positions count every value ever sent.
    next: usize,
    /// How many of the latest values the channel keeps for a receiver that has not taken them.
    places: usize,
    receivers: usize,
    senders: usize,
}

/// One sent value and how many receivers have not taken it yet.
struct Held<T> {
    value: Arc<T>,
    receivers: usize,
}

/// What a receiver finds at its position.
enum Taken<T> {
    Value(Arc<T>),
    /// The channel made room for newer values before the receiver took this many.
    Missed(usize),
    /// Every value sent so far was taken.
    Nothing,
    /// Every value was taken, and no sender is left to send another.
    Closed,
}

const COUNTED: &str =
    "a model holds far fewer endpoints and sends far fewer values than fit a count";
const REGISTERED: &str = "every endpoint and every value waiting for it was counted as it appeared";

/// A channel that keeps at least `capacity` values, with one sender and one receiver.
pub fn channel<T: Clone>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "broadcast channel capacity cannot be zero");
    let shared = Arc::new(Shared {
        log: Mutex::new(Log {
            held: VecDeque::new(),
            next: 0,
            // Tokio rounds the capacity up the same way.
            places: capacity.next_power_of_two(),
            receivers: 1,
            senders: 1,
        }),
        sent: Notify::new(),
    });
    let sender = Sender {
        shared: Arc::clone(&shared),
    };
    (sender, Receiver { shared, next: 0 })
}

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, Log<T>> {
        match self.log.lock() {
            Ok(guard) => guard,
            // Every change to the log is complete before anything under the lock can panic.
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

impl<T: Clone> Shared<T> {
    /// Wait for the value at `next` and take it.
    ///
    /// Registers for the next send before reading the log: a send after the read wakes the
    /// registration, and a send before it is in the log.
    async fn take_next(&self, next: &mut usize) -> Result<T, error::RecvError> {
        loop {
            let notified = self.sent.notified();
            let taken = self.lock().take(next);
            match taken {
                // Cloned after the lock is released, since a clone can be a scheduling point.
                Taken::Value(value) => return Ok(T::clone(&value)),
                Taken::Missed(values) => {
                    let values = u64::try_from(values)
                        .assured("a native target's pointer width is at most 64 bits");
                    return Err(error::RecvError::Lagged(values));
                }
                Taken::Closed => return Err(error::RecvError::Closed),
                Taken::Nothing => notified.await,
            }
        }
    }
}

impl<T> Log<T> {
    /// The position of the oldest value held, or of the next one when none is.
    fn oldest(&self) -> usize {
        self.next
            .checked_sub(self.held.len())
            .assured("the channel holds only values that were sent")
    }

    /// Append `value` for the receivers of now, and return what made room for it.
    fn push(&mut self, value: T) -> Option<Held<T>> {
        self.held.push_back(Held {
            value: Arc::new(value),
            receivers: self.receivers,
        });
        self.next = self.next.checked_add(1).assured(COUNTED);
        if self.held.len() > self.places {
            return self.held.pop_front();
        }
        None
    }

    /// Take the value at `next` for one receiver, and move the receiver past it.
    fn take(&mut self, next: &mut usize) -> Taken<T> {
        let oldest = self.oldest();
        if let Some(missed) = oldest.checked_sub(*next)
            && missed > 0
        {
            *next = oldest;
            return Taken::Missed(missed);
        }
        let place = next
            .checked_sub(oldest)
            .verified("a receiver behind the oldest value returned above");
        let Some(held) = self.held.get_mut(place) else {
            if self.senders == 0 {
                return Taken::Closed;
            }
            return Taken::Nothing;
        };
        held.receivers = held.receivers.checked_sub(1).assured(REGISTERED);
        let value = Arc::clone(&held.value);
        *next = next.checked_add(1).assured(COUNTED);
        // Only this value can leave now, and `value` holds it, so nothing is dropped under the lock.
        drop(self.release_taken());
        Taken::Value(value)
    }

    /// Remove the values every receiver has taken. A receiver takes the values in order, so they
    /// are always the oldest ones.
    fn release_taken(&mut self) -> Vec<Held<T>> {
        let mut released = Vec::new();
        while let Some(oldest) = self.held.front()
            && oldest.receivers == 0
        {
            released.extend(self.held.pop_front());
        }
        released
    }

    /// Release every value a dropped receiver at `next` had not taken.
    fn leave(&mut self, next: usize) -> Vec<Held<T>> {
        self.receivers = self.receivers.checked_sub(1).assured(REGISTERED);
        let positions = self.oldest()..;
        for (position, held) in positions.zip(&mut self.held) {
            if position >= next {
                held.receivers = held.receivers.checked_sub(1).assured(REGISTERED);
            }
        }
        self.release_taken()
    }
}

impl<T> Sender<T> {
    /// Send `value` to every receiver, and return how many there are. Fails, returning the value,
    /// when there is none.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's contract, \
                      which returns the unaccepted value"
        )
    )]
    pub fn send(&self, value: T) -> Result<usize, error::SendError<T>> {
        scheduling::point();
        let mut log = self.shared.lock();
        if log.receivers == 0 {
            return Err(error::SendError(value));
        }
        let receivers = log.receivers;
        let displaced = log.push(value);
        drop(log);
        // Dropped after the lock is released, since a drop can use the channel again.
        drop(displaced);
        self.shared.sent.notify_waiters();
        Ok(receivers)
    }

    /// A receiver of the values sent from now on.
    pub fn subscribe(&self) -> Receiver<T> {
        scheduling::point();
        let mut log = self.shared.lock();
        log.receivers = log.receivers.checked_add(1).assured(COUNTED);
        let next = log.next;
        drop(log);
        Receiver {
            shared: Arc::clone(&self.shared),
            next,
        }
    }
}

impl<T: Clone> Receiver<T> {
    /// Wait for the next value. Fails once with how many values this receiver missed, when the
    /// channel made room for newer ones, and fails for good once every sender was dropped and no
    /// value is left. A wait that is dropped takes nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "the modeled broadcast adapter must keep the external channel's contract"
        )
    )]
    pub async fn recv(&mut self) -> Result<T, error::RecvError> {
        self.shared.take_next(&mut self.next).await
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        let mut log = self.shared.lock();
        log.senders = log.senders.checked_add(1).assured(COUNTED);
        drop(log);
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut log = self.shared.lock();
        log.senders = log.senders.checked_sub(1).assured(REGISTERED);
        let closed = log.senders == 0;
        drop(log);
        if closed {
            self.shared.sent.notify_waiters_from_drop();
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let released = self.shared.lock().leave(self.next);
        drop(released);
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Sender").finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Receiver").finish_non_exhaustive()
    }
}
