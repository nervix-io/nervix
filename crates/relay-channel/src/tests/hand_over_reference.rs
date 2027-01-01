//! A sequential reference for places and inboxes used the way one hand-over point uses them.
//!
//! Layer: test harness.
//! - **Owns.** The oracle for who gets a place next, what each reader has not taken yet, and when a
//!   place is free again.
//! - **Depends on.** The public places and inbox, and Bolero.
//! - **Must not know.** Any production implementation state.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use meticulous::OptionExt as _;

use crate::{Inbox, Next, Place, Places, PlacesClosed, PlacesUsage, Reserved, Ticket};

const INPUT_BYTES: usize = 192;
const CASES: usize = 128;
const READERS: u8 = 3;

fn places(count: u8) -> NonZeroUsize {
    NonZeroUsize::new(usize::from(count)).assured("the property asks for at least one place")
}

/// One sender's position, by the order it asked in.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Waiting,
    Granted,
    Refused,
}

/// Who holds which place, written as whole lists that every step searches from the start.
struct Reference {
    capacity: NonZeroUsize,
    closed: bool,
    senders: BTreeMap<u16, Position>,
    /// The readers that have not taken an item yet, by the sender that handed it over.
    inside: BTreeMap<u16, BTreeSet<u8>>,
    /// What each open or ended reader has not taken yet, in the order it was handed over.
    readers: BTreeMap<u8, ReaderReference>,
}

#[derive(Default)]
struct ReaderReference {
    unread: VecDeque<u16>,
    ended: bool,
}

impl Reference {
    fn new() -> Self {
        Self {
            capacity: places(1),
            closed: false,
            senders: BTreeMap::new(),
            inside: BTreeMap::new(),
            readers: BTreeMap::new(),
        }
    }

    fn holding(&self, position: Position) -> usize {
        self.senders
            .values()
            .filter(|held| **held == position)
            .count()
    }

    fn taken(&self) -> usize {
        self.holding(Position::Granted)
            .checked_add(self.inside.len())
            .assured("the input bounds the number of senders")
    }

    /// Lets waiting senders in, the longest waiting first, as long as a place is free.
    fn advance(&mut self) {
        let waiting = self
            .senders
            .iter()
            .filter(|(_, position)| **position == Position::Waiting)
            .map(|(sender, _)| *sender)
            .collect::<Vec<_>>();
        for sender in waiting {
            let position = if self.closed {
                Position::Refused
            } else if self.taken() < self.capacity.get() {
                Position::Granted
            } else {
                return;
            };
            self.senders.insert(sender, position);
        }
    }

    fn ask(&mut self, sender: u16) {
        self.senders.insert(sender, Position::Waiting);
        self.advance();
    }

    /// The granted sender hands its item to every reader that still takes items.
    fn hand_over(&mut self, sender: u16) {
        self.senders.remove(&sender);
        let mut readers = BTreeSet::new();
        for (key, reader) in &mut self.readers {
            if !reader.ended {
                reader.unread.push_back(sender);
                readers.insert(*key);
            }
        }
        if !readers.is_empty() {
            self.inside.insert(sender, readers);
        }
        self.advance();
    }

    fn give_share_up(&mut self, item: u16, reader: u8) {
        let readers = self
            .inside
            .get_mut(&item)
            .assured("an unread item is inside until its last reader took it");
        readers.remove(&reader);
        if readers.is_empty() {
            self.inside.remove(&item);
        }
        self.advance();
    }

    fn read(&mut self, key: u8) -> Next<u16> {
        let reader = self
            .readers
            .get_mut(&key)
            .assured("the property reads through a joined reader");
        let Some(item) = reader.unread.pop_front() else {
            return if reader.ended {
                Next::Ended
            } else {
                Next::Empty
            };
        };
        self.give_share_up(item, key);
        Next::Item(item)
    }

    /// Takes one unread item back from a reader and reports whether it still had it.
    fn withdraw(&mut self, key: u8, item: u16) -> bool {
        let reader = self
            .readers
            .get_mut(&key)
            .assured("the property withdraws from a joined reader");
        let Some(position) = reader.unread.iter().position(|unread| *unread == item) else {
            return false;
        };
        reader.unread.remove(position);
        self.give_share_up(item, key);
        true
    }

    fn leave(&mut self, key: u8) -> Vec<u16> {
        let reader = self
            .readers
            .remove(&key)
            .assured("the property removes a joined reader");
        for item in &reader.unread {
            self.give_share_up(*item, key);
        }
        reader.unread.into()
    }

    fn usage(&self) -> PlacesUsage {
        PlacesUsage {
            capacity: self.capacity,
            taken: self.taken(),
            waiting: self.holding(Position::Waiting),
        }
    }
}

type Asking = Pin<Box<dyn Future<Output = Result<Reserved, PlacesClosed>>>>;

struct Delivery {
    item: u16,
    _place: Place,
}

#[derive(Default)]
struct Reader {
    inbox: Inbox<Delivery>,
    tickets: BTreeMap<u16, Ticket>,
}

struct Check {
    model: Reference,
    places: Places,
    asking: BTreeMap<u16, Asking>,
    readers: BTreeMap<u8, Reader>,
}

fn selected<K: Copy + Ord, V>(from: &BTreeMap<K, V>, arg: u8) -> Option<K> {
    let position = usize::from(arg).checked_rem(from.len())?;
    from.keys().nth(position).copied()
}

impl Check {
    fn new() -> Self {
        let model = Reference::new();
        Self {
            places: Places::new(model.capacity),
            model,
            asking: BTreeMap::new(),
            readers: BTreeMap::new(),
        }
    }

    fn poll(&mut self, sender: u16) {
        let mut cx = Context::from_waker(Waker::noop());
        let observed = self
            .asking
            .get_mut(&sender)
            .assured("the sender still asks")
            .as_mut()
            .poll(&mut cx);
        match (observed, self.model.senders[&sender]) {
            (Poll::Pending, Position::Waiting) => return,
            (Poll::Ready(Err(PlacesClosed)), Position::Refused) => {
                self.model.senders.remove(&sender);
            }
            (Poll::Ready(Ok(reserved)), Position::Granted) => {
                let place = reserved.occupy();
                for reader in self.readers.values_mut() {
                    let delivery = Delivery {
                        item: sender,
                        _place: place.clone(),
                    };
                    if let Ok(ticket) = reader.inbox.push(delivery) {
                        reader.tickets.insert(sender, ticket);
                    }
                }
                drop(place);
                self.model.hand_over(sender);
            }
            _ => panic!("sender {sender} was not served in the order the reference serves it"),
        }
        self.asking.remove(&sender);
    }

    fn apply(&mut self, step: usize, kind: u8, arg: u8) {
        let reader = selected(&self.readers, arg);
        match kind % 14 {
            0..=3 => {
                let sender =
                    u16::try_from(step).unwrap_or_else(|_| panic!("the input bounds the steps"));
                let line = self.places.clone();
                self.asking
                    .insert(sender, Box::pin(async move { line.take().await }));
                self.model.ask(sender);
                self.poll(sender);
            }
            4 | 5 => {
                if let Some(sender) = selected(&self.asking, arg) {
                    self.poll(sender);
                }
            }
            6..=8 => {
                if let Some(key) = reader {
                    let observed = match self.readers[&key].inbox.try_next() {
                        Next::Item(delivery) => Next::Item(delivery.item),
                        Next::Empty => Next::Empty,
                        Next::Ended => Next::Ended,
                    };
                    assert_eq!(observed, self.model.read(key));
                }
            }
            9 => {
                let key = arg % READERS;
                if let Some(leaving) = self.readers.remove(&key) {
                    let unread = leaving
                        .inbox
                        .end_and_take_unread()
                        .iter()
                        .map(|delivery| delivery.item)
                        .collect::<Vec<_>>();
                    assert_eq!(unread, self.model.leave(key));
                } else {
                    self.readers.insert(key, Reader::default());
                    self.model.readers.insert(key, ReaderReference::default());
                }
            }
            10 => {
                if let Some(sender) = selected(&self.asking, arg) {
                    self.asking.remove(&sender);
                    self.model.senders.remove(&sender);
                    self.model.advance();
                }
            }
            11 => {
                let capacity = places(arg % 4 + 1);
                self.places.resize(capacity);
                self.model.capacity = capacity;
                self.model.advance();
            }
            12 => {
                if let Some(key) = reader
                    && let Some(item) = selected(&self.readers[&key].tickets, step.to_le_bytes()[0])
                {
                    let ticket = self.readers[&key].tickets[&item];
                    let withdrawn = self.readers[&key].inbox.withdraw(ticket);
                    assert_eq!(withdrawn.is_some(), self.model.withdraw(key, item));
                }
            }
            13 => {
                if arg < 32 {
                    self.places.close();
                    self.model.closed = true;
                    self.model.advance();
                } else if let Some(key) = reader {
                    self.readers[&key].inbox.end();
                    self.model
                        .readers
                        .get_mut(&key)
                        .assured("both sides know the same readers")
                        .ended = true;
                }
            }
            _ => unreachable!("the input is reduced to a valid operation"),
        }
        self.compare();
    }

    fn compare(&self) {
        assert_eq!(self.places.usage(), self.model.usage());
        for (key, reader) in &self.readers {
            assert_eq!(reader.inbox.len(), self.model.readers[key].unread.len());
        }
    }
}

#[test]
fn bolero_every_item_reaches_every_reader_once_and_senders_are_served_in_order() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(INPUT_BYTES)
        .for_each(|bytes: &[u8]| {
            let mut check = Check::new();
            let (operations, _) = bytes.as_chunks::<2>();
            for (step, &[kind, arg]) in operations.iter().enumerate() {
                check.apply(step, kind, arg);
            }
            check.asking.clear();
            check.readers.clear();
            assert_eq!(
                check.places.usage().taken,
                0,
                "every place is free once its sender and its readers are gone"
            );
        });
}
