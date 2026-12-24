//! One reader's unread items, in the order they were handed to it.
//!
//! Layer: primitives.
//! - **Owns.** The order of the unread items, the withdrawal of one of them, the way to the newest
//!   of them, the reader's wake-up and the end of the hand-over.
//! - **Depends on.** The selected blocking lock.
//! - **Must not know.** What an item is, or who hands items over.
//!
//! An inbox sets no bound of its own. Whoever hands an item over holds a place for it, and the
//! places bound what waits here.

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
use nervix_primitives::sync::blocking::Mutex;

/// The items one reader has not taken yet. One reader takes them at a time.
pub struct Inbox<T>(Mutex<Unread<T>>);

/// Names one item that was handed over, so that it can be withdrawn while it is unread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
        Self(Mutex::new(Unread {
            slots: VecDeque::new(),
            items: 0,
            next_number: 0,
            reader: None,
            ended: false,
        }))
    }

    /// Hands `item` to the reader, or gives it back when the hand-over has ended.
    pub fn push(&self, item: T) -> Result<Ticket, T> {
        let (ticket, reader) = {
            let mut unread = self.0.lock();
            if unread.ended {
                return Err(item);
            }
            (unread.push(item), unread.reader.take())
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        Ok(ticket)
    }

    /// The next unread item, or the end once the hand-over has ended and every item was taken.
    pub fn poll_next(&self, cx: &Context<'_>) -> Poll<Option<T>> {
        let mut unread = self.0.lock();
        if let Some(item) = unread.pop() {
            return Poll::Ready(Some(item));
        }
        if unread.ended {
            return Poll::Ready(None);
        }
        match &mut unread.reader {
            Some(reader) => reader.clone_from(cx.waker()),
            None => unread.reader = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    pub fn try_next(&self) -> Next<T> {
        let mut unread = self.0.lock();
        if let Some(item) = unread.pop() {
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
        self.0.lock().withdraw(ticket)
    }

    /// How many items the reader has not taken yet.
    pub fn len(&self) -> usize {
        self.0.lock().items
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Lets `visit` change the newest item that is unread, if there is one. The reader takes every
    /// other item before it.
    ///
    /// `visit` runs while the inbox is locked, so it neither waits nor touches the inbox.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous change of an unread \
                                   item; local callback bodies remain checked")
    )]
    pub fn visit_last_unread(&self, visit: impl FnOnce(&mut T)) {
        let mut unread = self.0.lock();
        for slot in unread.slots.iter_mut().rev() {
            if let Some(item) = &mut slot.item {
                visit(item);
                return;
            }
        }
    }

    /// Ends the hand-over. The reader still takes what is unread, and sees the end after it.
    pub fn end(&self) {
        let reader = {
            let mut unread = self.0.lock();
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
            let mut unread = self.0.lock();
            unread.ended = true;
            unread.items = 0;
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
        let unread = self.0.lock();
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
    use std::task::{Context, Poll, Waker};

    use super::{Inbox, Next};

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

    #[test]
    fn the_last_unread_item_is_the_newest_that_nobody_took_or_withdrew() {
        let inbox = Inbox::new();
        inbox.visit_last_unread(|item| panic!("the empty inbox has no last item, not {item}"));
        assert!(inbox.push(1).is_ok());
        assert!(inbox.push(2).is_ok());
        let Ok(withdrawn) = inbox.push(3) else {
            panic!("the open inbox takes every item");
        };
        assert_eq!(inbox.withdraw(withdrawn), Some(3));
        inbox.visit_last_unread(|item| *item = 20);
        assert_eq!(inbox.try_next(), Next::Item(1));
        inbox.visit_last_unread(|item| *item = 21);
        assert_eq!(inbox.try_next(), Next::Item(21));
        inbox.visit_last_unread(|item| panic!("the reader took every item, {item} included"));
        assert_eq!(inbox.len(), 0);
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
            assert!(inbox.0.lock().slots.len() <= 2);
        }
        assert_eq!(inbox.try_next(), Next::Item(0));
        assert_eq!(inbox.try_next(), Next::Empty);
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
