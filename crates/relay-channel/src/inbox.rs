//! One reader's unread items, in the order they were handed to it.
//!
//! Layer: primitives.
//! - **Owns.** The order of the unread items, the withdrawal of one or of several that belong
//!   together, the way back of items another inbox had, the reader's look through what it has not
//!   taken, its wake-up and the end of the hand-over.
//! - **Depends on.** The selected blocking lock.
//! - **Must not know.** What an item is, or who hands items over.
//!
//! An inbox sets no bound of its own. Whoever hands an item over holds a place for it, and the
//! places bound what waits here.
//!
//! A reader takes its items from the front. One that sorts them instead looks through them, from any
//! item on, and takes out those it has a use for. What a caller's function decides about an item, it
//! decides while the inbox is locked, so it neither waits nor touches the inbox.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one reader",
        bound = "one synchronous hand-over, take or withdrawal; no guard crosses an await and \
                 nothing else is locked under it",
        reason = "the senders of one reader and the reader itself agree on one order of its items"
    )
)]

use std::{
    collections::VecDeque,
    fmt,
    task::{Context, Poll, Waker},
};

use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    atomic::{AtomicUsize, Ordering},
    blocking::Mutex,
};

/// The items one reader has not taken yet. One reader takes them at a time.
pub struct Inbox<T> {
    unread: Mutex<Unread<T>>,
    /// Mirrors `unread.items` under the lock so callers can check emptiness without nesting locks.
    items: AtomicUsize,
}

/// Names one item that was handed over, so that it can be withdrawn while it is unread. An item
/// handed over later has the greater ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Ticket(u64);

/// What a reader that does not wait found.
#[derive(Debug, PartialEq, Eq)]
pub enum Next<T> {
    Item(T),
    Empty,
    /// The hand-over ended and every item was taken.
    Ended,
}

struct Unread<T> {
    /// The items in the order they were handed over. A withdrawn item leaves an empty slot, so the
    /// numbers stay sorted and an item is found by its number.
    slots: VecDeque<Slot<T>>,
    /// How many slots still hold their item.
    items: usize,
    next_number: u64,
    reader: Option<Waker>,
    ended: bool,
}

struct Slot<T> {
    number: u64,
    item: Option<T>,
}

impl<T> Unread<T> {
    fn push(&mut self, item: T) -> Ticket {
        let number = self.next_number;
        self.next_number = number
            .checked_add(1)
            .assured("a reader cannot be handed 2^64 items while its process runs");
        self.slots.push_back(Slot {
            number,
            item: Some(item),
        });
        self.items = self
            .items
            .checked_add(1)
            .assured("every unread item occupies memory");
        Ticket(number)
    }

    fn pop(&mut self) -> Option<T> {
        while let Some(slot) = self.slots.pop_front() {
            if let Some(item) = slot.item {
                self.count_one_out();
                return Some(item);
            }
        }
        None
    }

    fn withdraw(&mut self, ticket: Ticket) -> Option<T> {
        let position = self
            .slots
            .binary_search_by_key(&ticket.0, |slot| slot.number)
            .ok()?;
        let slot = self
            .slots
            .get_mut(position)
            .verified("the search above found this position under the same lock");
        let item = slot.item.take()?;
        self.count_one_out();
        self.drop_empty_slots();
        Some(item)
    }

    /// Takes every item that `matches`, in order.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous decision about an unread item; local \
                      callback bodies remain checked"
        )
    )]
    fn take_matching(&mut self, mut matches: impl FnMut(&T) -> bool) -> Vec<T> {
        let mut taken = Vec::new();
        for slot in &mut self.slots {
            taken.extend(slot.item.take_if(|item| matches(item)));
        }
        self.items = self
            .items
            .checked_sub(taken.len())
            .assured("every item that leaves was counted when it was handed over");
        self.drop_empty_slots();
        taken
    }

    /// The oldest item handed over after the one `seen` names, or the oldest of all.
    fn first_after(&self, seen: Option<Ticket>) -> Option<(Ticket, &T)> {
        let from = match seen {
            Some(seen) => self.slots.partition_point(|slot| slot.number <= seen.0),
            None => 0,
        };
        for slot in self.slots.range(from..) {
            if let Some(item) = &slot.item {
                return Some((Ticket(slot.number), item));
            }
        }
        None
    }

    fn wake_later(&mut self, cx: &Context<'_>) {
        match &mut self.reader {
            Some(reader) => reader.clone_from(cx.waker()),
            None => self.reader = Some(cx.waker().clone()),
        }
    }

    fn count_one_out(&mut self) {
        self.items = self
            .items
            .checked_sub(1)
            .assured("the item that leaves was counted when it was handed over");
    }

    /// Keeps the empty slots of withdrawn items below the number of unread items. Each pass is paid
    /// for by the withdrawals since the one before it.
    fn drop_empty_slots(&mut self) {
        let empty = self
            .slots
            .len()
            .checked_sub(self.items)
            .assured("every unread item has a slot");
        if empty > self.items {
            self.slots.retain(|slot| slot.item.is_some());
        }
    }
}

impl<T> Inbox<T> {
    pub fn new() -> Self {
        Self::with_items(std::iter::empty())
    }

    /// An inbox that starts with `items` already unread, in order, without locking.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies initial items synchronously to build a \
                                   new inbox before any lock is shared")
    )]
    pub fn with_items(items: impl IntoIterator<Item = T>) -> Self {
        let mut unread = Unread {
            slots: VecDeque::new(),
            items: 0,
            next_number: 0,
            reader: None,
            ended: false,
        };
        for item in items {
            unread.push(item);
        }
        let count = unread.items;
        Self {
            unread: Mutex::new(unread),
            items: AtomicUsize::new(count),
        }
    }

    /// An inbox whose hand-over has already ended with nothing unread, without locking.
    pub fn ended() -> Self {
        Self {
            unread: Mutex::new(Unread {
                slots: VecDeque::new(),
                items: 0,
                next_number: 0,
                reader: None,
                ended: true,
            }),
            items: AtomicUsize::new(0),
        }
    }

    fn sync_items(&self, unread: &Unread<T>) {
        self.items.store(unread.items, Ordering::Release);
    }

    /// Hands `item` to the reader, or gives it back when the hand-over has ended.
    pub fn push(&self, item: T) -> Result<Ticket, T> {
        let (ticket, reader) = {
            let mut unread = self.unread.lock();
            if unread.ended {
                return Err(item);
            }
            let ticket = unread.push(item);
            self.sync_items(&unread);
            (ticket, unread.reader.take())
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        Ok(ticket)
    }

    /// The next unread item, or the end once the hand-over has ended and every item was taken.
    pub fn poll_next(&self, cx: &Context<'_>) -> Poll<Option<T>> {
        let mut unread = self.unread.lock();
        if let Some(item) = unread.pop() {
            self.sync_items(&unread);
            return Poll::Ready(Some(item));
        }
        if unread.ended {
            return Poll::Ready(None);
        }
        unread.wake_later(cx);
        Poll::Pending
    }

    pub fn try_next(&self) -> Next<T> {
        let mut unread = self.unread.lock();
        if let Some(item) = unread.pop() {
            self.sync_items(&unread);
            return Next::Item(item);
        }
        if unread.ended {
            Next::Ended
        } else {
            Next::Empty
        }
    }

    /// Takes back an item the reader has not taken yet.
    pub fn withdraw(&self, ticket: Ticket) -> Option<T> {
        let mut unread = self.unread.lock();
        let item = unread.withdraw(ticket)?;
        self.sync_items(&unread);
        Some(item)
    }

    /// Lets `look` see the oldest unread item that was handed over after the one `seen` names, or
    /// the oldest of all, and leaves it where it is. A reader that keeps the ticket which comes back
    /// goes through its items that way. It sees the end once the hand-over has ended and no unread
    /// item is left after `seen`.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous look at an unread item; local callback \
                      bodies remain checked"
        )
    )]
    pub fn poll_look<R>(
        &self,
        seen: Option<Ticket>,
        cx: &Context<'_>,
        look: impl FnOnce(&T) -> R,
    ) -> Poll<Option<(Ticket, R)>> {
        let mut unread = self.unread.lock();
        if let Some((ticket, item)) = unread.first_after(seen) {
            return Poll::Ready(Some((ticket, look(item))));
        }
        if unread.ended {
            return Poll::Ready(None);
        }
        unread.wake_later(cx);
        Poll::Pending
    }

    /// Lets `look` inspect the oldest unread item handed over after `seen`, or the oldest of all,
    /// without registering a waker or removing the item.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous look at an unread item; local callback \
                      bodies remain checked"
        )
    )]
    pub fn peek_after<R>(
        &self,
        seen: Option<Ticket>,
        look: impl FnOnce(&T) -> R,
    ) -> Option<(Ticket, R)> {
        let unread = self.unread.lock();
        let (ticket, item) = unread.first_after(seen)?;
        Some((ticket, look(item)))
    }

    /// The item handed over last among those unread.
    pub fn newest(&self) -> Option<Ticket> {
        let unread = self.unread.lock();
        for slot in unread.slots.iter().rev() {
            if slot.item.is_some() {
                return Some(Ticket(slot.number));
            }
        }
        None
    }

    /// The oldest unread item that was handed over after the one `seen` names, or the oldest of all.
    pub fn next_after(&self, seen: Option<Ticket>) -> Option<Ticket> {
        let unread = self.unread.lock();
        let (ticket, _) = unread.first_after(seen)?;
        Some(ticket)
    }

    /// Whether an item that `matches` is unread.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous decision about an unread item; local \
                      callback bodies remain checked"
        )
    )]
    pub fn contains(&self, mut matches: impl FnMut(&T) -> bool) -> bool {
        let unread = self.unread.lock();
        unread.slots.iter().any(|slot| match &slot.item {
            Some(item) => matches(item),
            None => false,
        })
    }

    /// Takes every unread item that `matches`, in order, and leaves the others.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous decision about an unread item; local \
                      callback bodies remain checked"
        )
    )]
    pub fn take_matching(&self, matches: impl FnMut(&T) -> bool) -> Vec<T> {
        let mut unread = self.unread.lock();
        let taken = unread.take_matching(matches);
        self.sync_items(&unread);
        taken
    }

    /// Hands the reader `items`, which came before every unread item that `follows` them. Those move
    /// behind `items` in the same step, in order, so nobody sees one ahead of them. Gives `items`
    /// back when the hand-over has ended.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies one synchronous decision about an unread item; local \
                      callback bodies remain checked"
        )
    )]
    pub fn push_ahead(&self, items: Vec<T>, follows: impl FnMut(&T) -> bool) -> Result<(), Vec<T>> {
        let reader = {
            let mut unread = self.unread.lock();
            if unread.ended {
                return Err(items);
            }
            let following = unread.take_matching(follows);
            for item in items.into_iter().chain(following) {
                unread.push(item);
            }
            self.sync_items(&unread);
            unread.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        Ok(())
    }

    /// How many items the reader has not taken yet.
    pub fn len(&self) -> usize {
        self.items.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Lets `visit` change every item that is unread, oldest first.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous change of an unread \
                                   item; local callback bodies remain checked")
    )]
    pub fn visit_unread(&self, mut visit: impl FnMut(&mut T)) {
        let mut unread = self.unread.lock();
        for slot in &mut unread.slots {
            if let Some(item) = &mut slot.item {
                visit(item);
            }
        }
    }

    /// Ends the hand-over. The reader still takes what is unread, and sees the end after it.
    pub fn end(&self) {
        let reader = {
            let mut unread = self.unread.lock();
            unread.ended = true;
            unread.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    /// Ends the hand-over and gives back everything unread, in order, for a reader that is gone.
    pub fn end_and_take_unread(&self) -> Vec<T> {
        let (slots, reader) = {
            let mut unread = self.unread.lock();
            unread.ended = true;
            unread.items = 0;
            self.sync_items(&unread);
            (std::mem::take(&mut unread.slots), unread.reader.take())
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        slots.into_iter().filter_map(|slot| slot.item).collect()
    }
}

impl<T> Default for Inbox<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> fmt::Debug for Inbox<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let unread = self.unread.lock();
        formatter
            .debug_struct("Inbox")
            .field("unread", &unread.items)
            .field("ended", &unread.ended)
            .finish()
    }
}

#[cfg(test)]
#[cfg(not(any(feature = "loom", feature = "shuttle")))]
mod tests {
    use std::task::{Context, Poll, Wake, Waker};

    use nervix_primitives::sync::{
        StdArc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::{Inbox, Next, Ticket};

    #[derive(Default)]
    struct CountedWakes(AtomicUsize);

    impl CountedWakes {
        fn count(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    impl Wake for CountedWakes {
        fn wake(self: StdArc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn a_reader_takes_every_item_in_order_and_then_sees_the_end() {
        let inbox = Inbox::new();
        let cx = Context::from_waker(Waker::noop());
        assert!(inbox.poll_next(&cx).is_pending());
        assert!(inbox.push(1).is_ok());
        assert!(inbox.push(2).is_ok());
        assert_eq!(inbox.len(), 2);
        assert_eq!(inbox.poll_next(&cx), Poll::Ready(Some(1)));
        inbox.end();
        assert_eq!(inbox.push(3), Err(3), "nothing is handed over past the end");
        assert_eq!(inbox.try_next(), Next::Item(2));
        assert_eq!(inbox.try_next(), Next::Ended);
        assert_eq!(inbox.poll_next(&cx), Poll::Ready(None));
    }

    #[test]
    fn an_open_inbox_without_an_item_is_empty_and_not_ended() {
        let inbox = Inbox::<u8>::new();
        assert_eq!(inbox.try_next(), Next::Empty);
        assert!(inbox.is_empty());
    }

    #[test]
    fn a_reader_learns_how_far_its_items_go_without_taking_one() {
        let inbox = Inbox::new();
        assert_eq!(inbox.newest(), None);
        assert_eq!(inbox.next_after(None), None);
        let tickets = (0..3)
            .map(|item| match inbox.push(item) {
                Ok(ticket) => ticket,
                Err(item) => panic!("the open inbox refused item {item}"),
            })
            .collect::<Vec<_>>();
        assert!(tickets[0] < tickets[1] && tickets[1] < tickets[2]);
        assert_eq!(inbox.newest(), Some(tickets[2]));
        assert_eq!(inbox.next_after(None), Some(tickets[0]));
        assert_eq!(inbox.next_after(Some(tickets[0])), Some(tickets[1]));
        assert_eq!(inbox.next_after(Some(tickets[2])), None);
        assert_eq!(inbox.withdraw(tickets[2]), Some(2));
        assert_eq!(
            inbox.newest(),
            Some(tickets[1]),
            "a withdrawn item is not among those unread"
        );
        assert_eq!(inbox.withdraw(tickets[1]), Some(1));
        assert_eq!(inbox.next_after(Some(tickets[0])), None);
        assert_eq!(inbox.len(), 1);
    }

    #[test]
    fn a_withdrawn_item_is_never_read_and_the_others_keep_their_order() {
        let inbox = Inbox::new();
        let tickets = (0..6)
            .map(|item| match inbox.push(item) {
                Ok(ticket) => ticket,
                Err(item) => panic!("the open inbox refused item {item}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(inbox.withdraw(tickets[0]), Some(0));
        assert_eq!(inbox.withdraw(tickets[3]), Some(3));
        assert_eq!(
            inbox.withdraw(tickets[3]),
            None,
            "an item is withdrawn once"
        );
        assert_eq!(inbox.withdraw(tickets[4]), Some(4));
        assert_eq!(inbox.len(), 3);
        assert_eq!(inbox.try_next(), Next::Item(1));
        assert_eq!(
            inbox.withdraw(tickets[1]),
            None,
            "the reader has it already"
        );
        assert_eq!(inbox.try_next(), Next::Item(2));
        assert_eq!(inbox.try_next(), Next::Item(5));
        assert_eq!(inbox.try_next(), Next::Empty);
    }

    /// Hands over `items` in order.
    fn handed(items: impl IntoIterator<Item = u32>) -> (Inbox<u32>, Vec<Ticket>) {
        let inbox = Inbox::new();
        let mut tickets = Vec::new();
        for item in items {
            let Ok(ticket) = inbox.push(item) else {
                panic!("the open inbox takes every item");
            };
            tickets.push(ticket);
        }
        (inbox, tickets)
    }

    fn unread(inbox: &Inbox<u32>) -> Vec<u32> {
        let mut unread = Vec::new();
        inbox.visit_unread(|item| unread.push(*item));
        assert_eq!(unread.len(), inbox.len());
        unread
    }

    #[test]
    fn a_visit_reaches_every_item_that_nobody_took_or_withdrew() {
        let (inbox, tickets) = handed([1, 2, 3, 4]);
        assert_eq!(inbox.withdraw(tickets[2]), Some(3));
        assert_eq!(inbox.try_next(), Next::Item(1));
        inbox.visit_unread(|item| *item *= 10);
        assert_eq!(inbox.try_next(), Next::Item(20));
        assert_eq!(inbox.try_next(), Next::Item(40));
        inbox.visit_unread(|item| panic!("the reader took every item, {item} included"));
    }

    #[test]
    fn a_reader_looks_through_its_items_and_leaves_them_where_they_are() {
        let (inbox, tickets) = handed([1, 2, 3, 4]);
        let cx = Context::from_waker(Waker::noop());
        assert_eq!(inbox.withdraw(tickets[1]), Some(2));
        let mut seen = None;
        for expected in [(tickets[0], 1), (tickets[2], 3), (tickets[3], 4)] {
            let Poll::Ready(Some((ticket, item))) = inbox.poll_look(seen, &cx, |item| *item) else {
                panic!("item {} waits after {seen:?}", expected.1);
            };
            assert_eq!((ticket, item), expected);
            seen = Some(ticket);
        }
        assert!(
            inbox.poll_look(seen, &cx, |item| *item).is_pending(),
            "the reader saw every item, and more may come"
        );
        assert_eq!(unread(&inbox), [1, 3, 4]);
        assert_eq!(
            inbox.poll_look(Some(tickets[1]), &cx, |item| *item),
            Poll::Ready(Some((tickets[2], 3))),
            "the ticket of an item that is gone still says where to go on"
        );
        inbox.end();
        assert_eq!(inbox.poll_look(seen, &cx, |item| *item), Poll::Ready(None));
        assert_eq!(
            inbox.poll_look(None, &cx, |item| *item),
            Poll::Ready(Some((tickets[0], 1))),
            "an item that is unread is found past the end of the hand-over"
        );
    }

    #[test]
    fn a_reader_that_looked_at_everything_hears_of_the_next_item_and_of_the_end() {
        let woken = StdArc::new(CountedWakes::default());
        let waker = Waker::from(woken.clone());
        let cx = Context::from_waker(&waker);
        let (inbox, tickets) = handed([1]);
        let seen = Some(tickets[0]);
        assert!(inbox.poll_look(seen, &cx, |item| *item).is_pending());
        assert!(inbox.push(2).is_ok());
        assert_eq!(woken.count(), 1);
        assert!(inbox.push(3).is_ok());
        assert_eq!(
            woken.count(),
            1,
            "nobody waits until the reader looks again"
        );
        let Poll::Ready(Some((seen, 2))) = inbox.poll_look(seen, &cx, |item| *item) else {
            panic!("the item that woke the reader is the next one");
        };
        let Poll::Ready(Some((seen, 3))) = inbox.poll_look(Some(seen), &cx, |item| *item) else {
            panic!("the item that came after it is the next one");
        };
        assert!(inbox.poll_look(Some(seen), &cx, |item| *item).is_pending());
        assert_eq!(inbox.push_ahead(vec![4], |_| false), Ok(()));
        assert_eq!(woken.count(), 2, "items that come back wake the reader too");
        let Poll::Ready(Some((seen, 4))) = inbox.poll_look(Some(seen), &cx, |item| *item) else {
            panic!("the item that came back is the next one");
        };
        assert!(inbox.poll_look(Some(seen), &cx, |item| *item).is_pending());
        inbox.end();
        assert_eq!(woken.count(), 3);
    }

    #[test]
    fn the_items_that_belong_together_leave_in_order_and_the_others_stay() {
        let (inbox, tickets) = handed(0..8);
        assert_eq!(inbox.withdraw(tickets[4]), Some(4));
        assert!(inbox.contains(|item| *item == 6));
        assert!(
            !inbox.contains(|item| *item == 4),
            "nobody finds an item that is gone"
        );
        assert_eq!(inbox.take_matching(|item| item % 2 == 0), [0, 2, 6]);
        assert!(!inbox.contains(|item| *item == 6));
        assert_eq!(inbox.take_matching(|item| item % 2 == 0), []);
        assert_eq!(unread(&inbox), [1, 3, 5, 7]);
        assert_eq!(
            inbox.withdraw(tickets[5]),
            Some(5),
            "the others keep their tickets"
        );
        assert_eq!(unread(&inbox), [1, 3, 7]);
    }

    #[test]
    fn items_that_come_back_go_ahead_of_those_that_follow_them() {
        let (inbox, tickets) = handed([11, 21, 12, 22]);
        // Items 1 to 9 of the first ten came before the items 11 to 19, which follow them.
        assert_eq!(inbox.push_ahead(vec![1, 2], |item| *item < 20), Ok(()));
        assert_eq!(unread(&inbox), [21, 22, 1, 2, 11, 12]);
        assert_eq!(
            inbox.withdraw(tickets[0]),
            None,
            "an item that moved is new to a reader that looked past it"
        );
        let cx = Context::from_waker(Waker::noop());
        let after_the_others = inbox.poll_look(Some(tickets[3]), &cx, |item| *item);
        let Poll::Ready(Some((_, 1))) = after_the_others else {
            panic!(
                "what came back is unread after everything the reader saw: {after_the_others:?}"
            );
        };
        inbox.end();
        assert_eq!(inbox.push_ahead(vec![3, 4], |_| true), Err(vec![3, 4]));
        assert_eq!(unread(&inbox), [21, 22, 1, 2, 11, 12]);
    }

    #[test]
    fn withdrawn_items_leave_no_growing_trace_behind_an_unread_one() {
        let inbox = Inbox::new();
        assert!(inbox.push(0).is_ok());
        for item in 1..100 {
            let Ok(ticket) = inbox.push(item) else {
                panic!("the open inbox takes every item");
            };
            assert_eq!(inbox.withdraw(ticket), Some(item));
            assert!(inbox.unread.lock().slots.len() <= 2);
        }
        for item in 1..100 {
            assert!(inbox.push(item).is_ok());
            assert!(inbox.push(item).is_ok());
            assert_eq!(inbox.take_matching(|unread| *unread == item), [item, item]);
            assert!(inbox.unread.lock().slots.len() <= 2);
        }
        assert_eq!(inbox.try_next(), Next::Item(0));
        assert_eq!(inbox.try_next(), Next::Empty);
    }

    #[test]
    fn with_items_and_ended_start_with_exact_counts() {
        let inbox = Inbox::with_items([10, 20, 30]);
        assert_eq!(inbox.len(), 3);
        assert!(!inbox.is_empty());
        assert_eq!(inbox.try_next(), Next::Item(10));
        assert_eq!(inbox.len(), 2);
        assert_eq!(inbox.end_and_take_unread(), [20, 30]);
        assert_eq!(inbox.len(), 0);
        assert!(inbox.is_empty());

        let ended = Inbox::<i32>::ended();
        assert!(ended.is_empty());
        assert_eq!(ended.push(1), Err(1));
        assert_eq!(ended.try_next(), Next::Ended);
    }

    #[test]
    fn an_inbox_whose_reader_is_gone_gives_back_what_it_had_not_taken() {
        let inbox = Inbox::new();
        let mut tickets = Vec::new();
        for item in 0..4 {
            let Ok(ticket) = inbox.push(item) else {
                panic!("the open inbox takes every item");
            };
            tickets.push(ticket);
        }
        assert_eq!(inbox.try_next(), Next::Item(0));
        assert_eq!(inbox.withdraw(tickets[2]), Some(2));
        assert_eq!(inbox.end_and_take_unread(), [1, 3]);
        assert!(inbox.is_empty());
        assert_eq!(inbox.push(4), Err(4));
        assert_eq!(inbox.try_next(), Next::Ended);
    }
}
