//! Places that each hold one item, given to senders in the order they asked.
//!
//! Layer: primitives.
//! - **Owns.** The number of places, the line of waiting senders, the grant of a free place to the
//!   sender that has waited longest, and the return of a place once its item is gone.
//! - **Depends on.** The selected blocking lock and shared ownership.
//! - **Must not know.** What an item is, who reads it, or where it waits to be read.
//!
//! A free place is given to one sender and is never announced for several to race for. A sender
//! that leaves the line, or gives back the place it was granted, lets the next one in.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one line of senders",
        bound = "one synchronous update of the line; no guard crosses an await and nothing else \
                 is locked under it",
        reason = "granting a place and returning it each decide over the whole line at once"
    )
)]

use std::{
    collections::VecDeque,
    fmt,
    future::poll_fn,
    num::NonZeroUsize,
    task::{Context, Poll, Waker},
};

use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    blocking::Mutex,
};

/// A number of places and the line of senders that wait for one. A clone is another handle to the
/// same line.
#[derive(Clone)]
pub struct Places(Arc<PlacesInner>);

struct PlacesInner {
    line: Mutex<Line>,
    /// Mirrors `line.taken` under the lock so callers can read it without nesting locks.
    taken: AtomicUsize,
}

/// The line was closed, so no further sender gets a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacesClosed;

/// What asking for a place without waiting found.
#[derive(Debug)]
pub enum TryTake {
    Reserved(Reserved),
    /// Every place is taken, or another sender already waits for one.
    Taken,
    Closed,
}

/// How a line stands at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacesUsage {
    pub capacity: NonZeroUsize,
    /// The places a sender was granted or an item occupies. It exceeds the capacity after a shrink
    /// until enough items are gone.
    pub taken: usize,
    /// The senders that wait for a place.
    pub waiting: usize,
}

struct Line {
    capacity: NonZeroUsize,
    taken: usize,
    /// The waiting senders in the order they asked, by the ticket each one drew.
    waiting: VecDeque<WaitingSender>,
    next_ticket: u64,
    /// Every ticket below this one has left the line: its sender was granted a place or gave up.
    served_below: u64,
    closed: bool,
}

struct WaitingSender {
    ticket: u64,
    waker: Waker,
}

impl Line {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity,
            taken: 0,
            waiting: VecDeque::new(),
            next_ticket: 0,
            served_below: 0,
            closed: false,
        }
    }

    fn has_room(&self) -> bool {
        self.taken < self.capacity.get()
    }

    fn occupy_one(&mut self) {
        self.taken = self
            .taken
            .checked_add(1)
            .assured("every taken place is held by a value in memory");
    }

    /// Takes a free place for a sender that has not waited. A sender that already waits goes first,
    /// so a place it is about to get is never taken past it.
    fn take_free(&mut self) -> Option<()> {
        if !self.waiting.is_empty() || !self.has_room() {
            return None;
        }
        self.occupy_one();
        Some(())
    }

    fn join(&mut self, waker: Waker) -> u64 {
        let ticket = self.next_ticket;
        self.next_ticket = ticket
            .checked_add(1)
            .assured("a line cannot queue 2^64 senders while its process runs");
        self.waiting.push_back(WaitingSender { ticket, waker });
        ticket
    }

    /// Grants a free place to the sender that has waited longest and hands over its waker.
    fn grant_next(&mut self) -> Option<Waker> {
        if !self.has_room() {
            return None;
        }
        let next = self.waiting.pop_front()?;
        self.occupy_one();
        self.served_below = next
            .ticket
            .checked_add(1)
            .assured("the ticket after this one was reserved when this one was drawn");
        Some(next.waker)
    }

    fn give_back(&mut self) -> Option<Waker> {
        self.taken = self
            .taken
            .checked_sub(1)
            .assured("each taken place is given back once");
        self.grant_next()
    }

    fn position_of(&self, ticket: u64) -> Option<usize> {
        self.waiting
            .binary_search_by_key(&ticket, |sender| sender.ticket)
            .ok()
    }
}

impl Places {
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self(Arc::new(PlacesInner {
            line: Mutex::new(Line::new(capacity)),
            taken: AtomicUsize::new(0),
        }))
    }

    fn sync_taken(&self, line: &Line) {
        self.0.taken.store(line.taken, Ordering::Release);
    }

    /// The places currently granted to senders or occupied by items, without locking the line.
    pub fn taken(&self) -> usize {
        self.0.taken.load(Ordering::Acquire)
    }

    /// Waits in line for a place. Senders get theirs in the order they asked.
    ///
    /// Dropping the wait leaves the line. A place that was granted just before goes to the next
    /// sender.
    pub async fn take(&self) -> Result<Reserved, PlacesClosed> {
        let mut turn = Turn {
            places: self,
            stage: TurnStage::Asking,
        };
        poll_fn(|cx| turn.poll(cx)).await
    }

    /// Takes a place only when one is free and no sender waits for it.
    pub fn try_take(&self) -> TryTake {
        let mut line = self.0.line.lock();
        if line.closed {
            return TryTake::Closed;
        }
        match line.take_free() {
            Some(()) => {
                self.sync_taken(&line);
                TryTake::Reserved(self.reserved())
            }
            None => TryTake::Taken,
        }
    }

    /// Changes the number of places. Items above a lower number keep theirs until they are gone.
    pub fn resize(&self, capacity: NonZeroUsize) {
        self.resize_with(|| capacity);
    }

    /// Reads the next number of places under the line's lock and applies it in one step, so two
    /// concurrent readers of a shared capacity never leave an earlier value standing.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller reads the new capacity synchronously under the \
                                   line's bounded lock")
    )]
    pub fn resize_with(&self, capacity: impl FnOnce() -> NonZeroUsize) {
        let mut granted = Vec::new();
        {
            let mut line = self.0.line.lock();
            line.capacity = capacity();
            while let Some(waker) = line.grant_next() {
                granted.push(waker);
            }
            self.sync_taken(&line);
        }
        for waker in granted {
            waker.wake();
        }
    }

    /// Lets no further sender in and ends the wait of every sender in line. A place that was
    /// already granted stays the sender's.
    pub fn close(&self) {
        let ended = {
            let mut line = self.0.line.lock();
            line.closed = true;
            std::mem::take(&mut line.waiting)
        };
        for sender in ended {
            sender.waker.wake();
        }
    }

    pub fn usage(&self) -> PlacesUsage {
        let line = self.0.line.lock();
        PlacesUsage {
            capacity: line.capacity,
            taken: line.taken,
            waiting: line.waiting.len(),
        }
    }

    /// The handle of a place this line has already counted as taken.
    fn reserved(&self) -> Reserved {
        Reserved(TakenPlace {
            places: self.clone(),
        })
    }

    fn give_back(&self) {
        let granted = {
            let mut line = self.0.line.lock();
            let granted = line.give_back();
            self.sync_taken(&line);
            granted
        };
        if let Some(waker) = granted {
            waker.wake();
        }
    }
}

impl fmt::Debug for Places {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Places")
            .field(&self.usage())
            .finish()
    }
}

/// One sender's wait for a place.
struct Turn<'line> {
    places: &'line Places,
    stage: TurnStage,
}

#[derive(Clone, Copy)]
enum TurnStage {
    Asking,
    InLine { ticket: u64 },
    Over,
}

impl Turn<'_> {
    fn poll(&mut self, cx: &Context<'_>) -> Poll<Result<Reserved, PlacesClosed>> {
        let mut line = self.places.0.line.lock();
        let ticket = match self.stage {
            TurnStage::Asking => {
                if line.closed {
                    self.stage = TurnStage::Over;
                    return Poll::Ready(Err(PlacesClosed));
                }
                if line.take_free().is_some() {
                    self.places.sync_taken(&line);
                    self.stage = TurnStage::Over;
                    return Poll::Ready(Ok(self.places.reserved()));
                }
                let ticket = line.join(cx.waker().clone());
                self.stage = TurnStage::InLine { ticket };
                return Poll::Pending;
            }
            TurnStage::InLine { ticket } => ticket,
            TurnStage::Over => unreachable!("a finished wait is not polled again"),
        };
        // Only this wait gives its own ticket up, so a ticket that left the line was granted.
        if ticket < line.served_below {
            self.stage = TurnStage::Over;
            return Poll::Ready(Ok(self.places.reserved()));
        }
        let Some(position) = line.position_of(ticket) else {
            self.stage = TurnStage::Over;
            return Poll::Ready(Err(PlacesClosed));
        };
        let sender = line
            .waiting
            .get_mut(position)
            .verified("the search above found this position under the same lock");
        sender.waker.clone_from(cx.waker());
        Poll::Pending
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let TurnStage::InLine { ticket } = self.stage else {
            return;
        };
        let (left, granted) = {
            let mut line = self.places.0.line.lock();
            if ticket < line.served_below {
                let granted = line.give_back();
                self.places.sync_taken(&line);
                (None, granted)
            } else if let Some(position) = line.position_of(ticket) {
                (line.waiting.remove(position), None)
            } else {
                // The line was closed, which ended this wait already.
                (None, None)
            }
        };
        drop(left);
        if let Some(waker) = granted {
            waker.wake();
        }
    }
}

/// A place granted to one sender and not used yet. Dropping it lets the next sender in.
#[derive(Debug)]
#[must_use = "a reserved place that is dropped goes to the next sender"]
pub struct Reserved(TakenPlace);

impl Reserved {
    /// Puts an item into the place. The place is free again once the returned share and every
    /// clone of it are gone, so each reader of the item holds one until it has taken the item.
    pub fn occupy(self) -> Place {
        Place(Arc::new(self.0))
    }
}

/// A share of the place one item occupies.
#[derive(Debug, Clone)]
pub struct Place(#[expect(dead_code, reason = "a share only holds the place")] Arc<TakenPlace>);

/// One place counted as taken. Dropping it gives the place back.
#[derive(Debug)]
struct TakenPlace {
    places: Places,
}

impl Drop for TakenPlace {
    fn drop(&mut self) {
        self.places.give_back();
    }
}

#[cfg(test)]
#[cfg(not(any(feature = "loom", feature = "shuttle")))]
mod tests {
    use std::{
        num::NonZeroUsize,
        pin::pin,
        task::{Context, Poll, Waker},
    };

    use meticulous::OptionExt as _;

    use super::{Places, PlacesClosed, PlacesUsage, TryTake};

    fn capacity(places: usize) -> NonZeroUsize {
        NonZeroUsize::new(places).assured("a test line has at least one place")
    }

    fn reserved(places: &Places) -> super::Reserved {
        let TryTake::Reserved(reserved) = places.try_take() else {
            panic!("the test asks while a place is free");
        };
        reserved
    }

    fn usage(places: usize, taken: usize, waiting: usize) -> PlacesUsage {
        PlacesUsage {
            capacity: capacity(places),
            taken,
            waiting,
        }
    }

    #[test]
    fn a_place_is_free_once_the_last_share_of_its_item_is_gone() {
        let places = Places::new(capacity(1));
        let first = reserved(&places).occupy();
        let second = first.clone();
        assert!(matches!(places.try_take(), TryTake::Taken));
        drop(first);
        assert_eq!(places.usage(), usage(1, 1, 0));
        drop(second);
        assert_eq!(places.usage(), usage(1, 0, 0));
        assert!(matches!(places.try_take(), TryTake::Reserved(_)));
    }

    #[test]
    fn waiting_senders_get_their_places_in_the_order_they_asked() {
        let places = Places::new(capacity(1));
        let mut cx = Context::from_waker(Waker::noop());
        let held = reserved(&places);
        let mut first = pin!(places.take());
        let mut second = pin!(places.take());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert_eq!(places.usage(), usage(1, 1, 2));

        drop(held);
        assert!(
            second.as_mut().poll(&mut cx).is_pending(),
            "the place goes to the sender that asked first, whoever looks first"
        );
        assert!(
            matches!(places.try_take(), TryTake::Taken),
            "a sender that has not waited never passes the line"
        );
        let Poll::Ready(Ok(granted)) = first.as_mut().poll(&mut cx) else {
            panic!("the first sender was granted the place");
        };
        assert!(second.as_mut().poll(&mut cx).is_pending());
        drop(granted);
        assert!(matches!(second.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
        assert_eq!(places.usage(), usage(1, 0, 0));
    }

    #[test]
    fn a_sender_that_leaves_the_line_gives_back_its_turn_once() {
        let places = Places::new(capacity(1));
        let mut cx = Context::from_waker(Waker::noop());
        let held = reserved(&places);
        let mut last = pin!(places.take());
        {
            let mut granted = pin!(places.take());
            let mut waiting = pin!(places.take());
            assert!(granted.as_mut().poll(&mut cx).is_pending());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
            assert!(last.as_mut().poll(&mut cx).is_pending());
            assert_eq!(places.usage(), usage(1, 1, 3));
            drop(held);
            assert_eq!(
                places.usage(),
                usage(1, 1, 2),
                "the first sender was granted the place and has not seen it"
            );
        }
        let Poll::Ready(Ok(granted)) = last.as_mut().poll(&mut cx) else {
            panic!("both senders before it left the line");
        };
        assert_eq!(places.usage(), usage(1, 1, 0));
        drop(granted);
        assert_eq!(places.usage(), usage(1, 0, 0));
    }

    #[test]
    fn a_wait_that_never_began_takes_no_turn() {
        let places = Places::new(capacity(1));
        let held = reserved(&places);
        drop(places.take());
        assert_eq!(places.usage(), usage(1, 1, 0));
        drop(held);
        assert_eq!(places.usage(), usage(1, 0, 0));
    }

    #[test]
    fn a_shrink_keeps_what_is_inside_and_lets_nobody_in_above_the_new_number() {
        let places = Places::new(capacity(2));
        let mut cx = Context::from_waker(Waker::noop());
        let first = reserved(&places).occupy();
        let second = reserved(&places).occupy();
        places.resize(capacity(1));
        assert_eq!(places.usage(), usage(1, 2, 0));
        let mut waiting = pin!(places.take());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(first);
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert_eq!(places.usage(), usage(1, 1, 1));
        drop(second);
        assert!(matches!(waiting.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
    }

    #[test]
    fn a_growth_lets_in_as_many_waiting_senders_as_there_are_new_places() {
        let places = Places::new(capacity(1));
        let mut cx = Context::from_waker(Waker::noop());
        let _held = reserved(&places);
        let mut first = pin!(places.take());
        let mut second = pin!(places.take());
        let mut third = pin!(places.take());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(third.as_mut().poll(&mut cx).is_pending());
        places.resize(capacity(3));
        assert_eq!(places.usage(), usage(3, 3, 1));
        let Poll::Ready(Ok(_first)) = first.as_mut().poll(&mut cx) else {
            panic!("the first sender got one of the new places");
        };
        let Poll::Ready(Ok(_second)) = second.as_mut().poll(&mut cx) else {
            panic!("the second sender got the other new place");
        };
        assert!(third.as_mut().poll(&mut cx).is_pending());
    }

    #[test]
    fn closing_ends_the_line_and_leaves_a_granted_place_to_its_sender() {
        let places = Places::new(capacity(1));
        let mut cx = Context::from_waker(Waker::noop());
        let held = reserved(&places);
        let mut granted = pin!(places.take());
        let mut waiting = pin!(places.take());
        assert!(granted.as_mut().poll(&mut cx).is_pending());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        drop(held);
        places.close();
        let Poll::Ready(Ok(place)) = granted.as_mut().poll(&mut cx) else {
            panic!("the place was granted before the line closed");
        };
        assert!(matches!(
            waiting.as_mut().poll(&mut cx),
            Poll::Ready(Err(PlacesClosed))
        ));
        assert!(matches!(places.try_take(), TryTake::Closed));
        assert_eq!(places.usage(), usage(1, 1, 0));
        drop(place);
        assert_eq!(places.usage(), usage(1, 0, 0));
        let mut late = pin!(places.take());
        assert!(matches!(
            late.as_mut().poll(&mut cx),
            Poll::Ready(Err(PlacesClosed))
        ));
    }

    #[test]
    fn a_wait_dropped_after_the_line_closed_gives_nothing_back() {
        let places = Places::new(capacity(1));
        let mut cx = Context::from_waker(Waker::noop());
        let _held = reserved(&places);
        {
            let mut waiting = pin!(places.take());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
            places.close();
        }
        assert_eq!(places.usage(), usage(1, 1, 0));
    }

    #[test]
    fn resize_with_and_taken_track_occupancy_without_locking() {
        let places = Places::new(capacity(1));
        assert_eq!(places.taken(), 0);
        let first = reserved(&places);
        assert_eq!(places.taken(), 1);
        let mut cx = Context::from_waker(Waker::noop());
        let mut second = pin!(places.take());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        places.resize_with(|| capacity(2));
        assert_eq!(places.taken(), 2);
        let Poll::Ready(Ok(second)) = second.as_mut().poll(&mut cx) else {
            panic!("the waiting sender got the new place");
        };
        drop(first);
        assert_eq!(places.taken(), 1);
        drop(second);
        assert_eq!(places.taken(), 0);
    }
}
