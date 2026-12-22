//! Granting places and handing items to readers, explored through the public owners.
//!
//! Layer: test harness.
//! - **Owns.** The schedules in which senders ask, leave and close while items are taken.
//! - **Depends on.** The public places and inbox, and the Shuttle harness.
//! - **Must not know.** Product models.

use std::{
    future::{Future, poll_fn},
    num::NonZeroUsize,
    pin::Pin,
    task::Poll,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    runtime::Builder,
    sync::{Arc, blocking::Mutex},
    task::spawn,
};

use crate::{Inbox, Place, Places, PlacesClosed, Reserved, TryTake};

fn check<F, Fut>(scenario: F)
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = ()>,
{
    check_random_and_pct(move || {
        Builder::new_current_thread()
            .build()
            .assured("Shuttle can create a current-thread runtime")
            .block_on(scenario());
    });
}

fn capacity(places: usize) -> NonZeroUsize {
    NonZeroUsize::new(places).assured("a modeled line has at least one place")
}

fn item_in_the_only_place(places: &Places) -> Place {
    let TryTake::Reserved(reserved) = places.try_take() else {
        panic!("the model fills the place while it is free");
    };
    reserved.occupy()
}

async fn once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

/// What a sender does with its place: it notes its turn and lets the next sender in.
fn note_turn(turns: &Mutex<Vec<u8>>, sender: u8, granted: Result<Reserved, PlacesClosed>) {
    let reserved = granted.assured("no check that notes turns closes the line");
    turns.lock().push(sender);
    drop(reserved);
}

#[test]
fn shuttle_a_freed_place_goes_to_the_sender_that_has_waited_longest() {
    check(|| async {
        let places = Places::new(capacity(1));
        let item = item_in_the_only_place(&places);
        let turns = Arc::new(Mutex::new(Vec::new()));
        let mut senders = Vec::new();
        for sender in [1, 2] {
            let line = places.clone();
            let turns = turns.clone();
            let mut turn = Box::pin(async move { line.take().await });
            assert!(once(turn.as_mut()).await.is_pending());
            senders.push(spawn(async move {
                note_turn(&turns, sender, turn.await);
            }));
        }
        let late = {
            let places = places.clone();
            let turns = turns.clone();
            spawn(async move {
                let granted = places.take().await;
                note_turn(&turns, 3, granted);
            })
        };
        let other_reader = item.clone();
        let reader = spawn(async move { drop(other_reader) });
        drop(item);
        reader.await.assured("the reader gave its share up");
        for sender in senders {
            sender.await.assured("a waiting sender gets its turn");
        }
        late.await.assured("the late sender gets its turn");
        assert_eq!(*turns.lock(), [1, 2, 3]);
        assert_eq!(places.usage().taken, 0);
    });
}

#[test]
fn shuttle_a_sender_leaving_as_it_is_granted_passes_the_place_on() {
    check(|| async {
        let places = Places::new(capacity(1));
        let item = item_in_the_only_place(&places);
        let line = places.clone();
        let mut leaving = Box::pin(async move { line.take().await });
        assert!(once(leaving.as_mut()).await.is_pending());
        let line = places.clone();
        let mut staying = Box::pin(async move { line.take().await });
        assert!(once(staying.as_mut()).await.is_pending());
        let reader = spawn(async move { drop(item) });
        let leaver = spawn(async move { drop(leaving) });
        let granted = staying.await.assured("the line stays open");
        assert_eq!(places.usage().taken, 1);
        assert_eq!(places.usage().waiting, 0);
        drop(granted);
        reader.await.assured("the reader took the item");
        leaver.await.assured("the sender left the line");
        assert_eq!(places.usage().taken, 0);
    });
}

#[test]
fn shuttle_growing_a_full_line_lets_a_waiting_sender_in_without_a_read() {
    check(|| async {
        let places = Places::new(capacity(1));
        let item = item_in_the_only_place(&places);
        let growing = {
            let places = places.clone();
            spawn(async move { places.resize(capacity(2)) })
        };
        let granted = places.take().await.assured("the line stays open");
        growing.await.assured("the growth finished");
        assert_eq!(places.usage().taken, 2);
        drop(granted);
        drop(item);
        assert_eq!(places.usage().taken, 0);
    });
}

#[test]
fn shuttle_closing_the_line_ends_every_wait_it_did_not_serve() {
    check(|| async {
        let places = Places::new(capacity(1));
        let item = item_in_the_only_place(&places);
        let mut senders = Vec::new();
        for _ in 0..2 {
            let places = places.clone();
            senders.push(spawn(async move {
                match places.take().await {
                    Ok(reserved) => drop(reserved),
                    Err(PlacesClosed) => {}
                }
            }));
        }
        let closing = {
            let places = places.clone();
            spawn(async move { places.close() })
        };
        drop(item);
        closing.await.assured("the line closed");
        for sender in senders {
            sender
                .await
                .assured("the wait ended with a place or with the line");
        }
        let usage = places.usage();
        assert_eq!((usage.taken, usage.waiting), (0, 0));
        assert!(matches!(places.try_take(), TryTake::Closed));
    });
}

#[test]
fn shuttle_a_reader_never_misses_an_item_handed_over_while_it_looks() {
    check(|| async {
        let inbox = Arc::new(Inbox::new());
        let mut senders = Vec::new();
        for item in [1_u8, 2] {
            let inbox = inbox.clone();
            senders.push(spawn(async move {
                assert!(inbox.push(item).is_ok(), "the hand-over is still open");
            }));
        }
        let reading = {
            let inbox = inbox.clone();
            spawn(async move {
                let mut taken = Vec::new();
                while let Some(item) = poll_fn(|cx| inbox.poll_next(cx)).await {
                    taken.push(item);
                }
                taken
            })
        };
        for sender in senders {
            sender.await.assured("the item was handed over");
        }
        inbox.end();
        let mut taken = reading
            .await
            .assured("the reader took everything and saw the end");
        taken.sort_unstable();
        assert_eq!(taken, [1, 2]);
    });
}

#[test]
fn shuttle_a_withdrawn_item_is_taken_back_or_read_and_frees_its_place_once() {
    check(|| async {
        let places = Places::new(capacity(1));
        let inbox = Arc::new(Inbox::new());
        let Ok(ticket) = inbox.push(item_in_the_only_place(&places)) else {
            panic!("the hand-over is still open");
        };
        let withdrawing = {
            let inbox = inbox.clone();
            spawn(async move { inbox.withdraw(ticket).is_some() })
        };
        let reading = {
            let inbox = inbox.clone();
            spawn(async move { poll_fn(|cx| inbox.poll_next(cx)).await.is_some() })
        };
        let next = places.take().await.assured("the line stays open");
        let withdrawn = withdrawing.await.assured("the withdrawal finished");
        inbox.end();
        let read = reading.await.assured("the reader saw the item or the end");
        assert!(withdrawn != read, "exactly one of them got the item");
        assert_eq!(places.usage().taken, 1);
        drop(next);
        assert_eq!(places.usage().taken, 0);
    });
}
