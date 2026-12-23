//! One loaded copy of something expensive to load, for each key, shared by everyone who holds it.
//!
//! Layer: data plane.
//! Owns: which key has a copy loaded or loading on this node, the one load that concurrent first
//! uses of a key share, and the release of a copy with the last of its holders.
//! Depends on: the primitive boundary's concurrent map and watch channel.
//! Must not know: what is loaded, how it is loaded or what holds it.
//!
//! The first use of a key that has no copy loads it; every use that arrives while that load runs
//! waits for its end, without holding anything, and then takes the copy the load left. A copy is
//! held strongly only by its users; the map keeps it weakly, so the copy is released with its last
//! user and its entry leaves the map with it. A load that fails or is withdrawn leaves the key
//! without a copy, and the next use loads it again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "shares one loaded copy among the branch parts of a node"
    )
)]

use std::hash::Hash;

use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{StdArc, StdWeak, watch},
};
use nervix_recovery::Discarded as _;

/// What the map knows of one key.
enum Slot<K: Eq + Hash, T> {
    /// A first use is loading the key's copy. A later use waits until the load ends: the sender
    /// is dropped then, whatever the outcome.
    Loading(watch::Receiver<()>),
    /// The key's copy, held only by its users.
    Loaded(StdWeak<Shared<K, T>>),
}

type Slots<K, T> = DashMap<K, Slot<K, T>>;

/// The copies of a node, at most one for each key.
pub(crate) struct SharedLoads<K: Eq + Hash, T> {
    slots: StdArc<Slots<K, T>>,
}

impl<K: Eq + Hash, T> Default for SharedLoads<K, T> {
    fn default() -> Self {
        Self {
            slots: StdArc::new(DashMap::new()),
        }
    }
}

impl<K: Eq + Hash, T> Clone for SharedLoads<K, T> {
    fn clone(&self) -> Self {
        Self {
            slots: StdArc::clone(&self.slots),
        }
    }
}

/// A loaded copy of `T` for one key, which its users share. Dropping the last user releases it
/// and removes its key's entry.
#[derive(Debug)]
pub(crate) struct Shared<K: Eq + Hash, T> {
    value: T,
    key: K,
    slots: StdWeak<Slots<K, T>>,
}

/// What a use of a key gets: the copy, or the duty to load it.
pub(crate) enum Acquired<K: Eq + Hash, T> {
    Loaded(StdArc<Shared<K, T>>),
    Load(Loading<K, T>),
}

/// The duty to load one key's copy. Completing it publishes the copy to every use that waits for
/// it; dropping it uncompleted, as a failed or withdrawn load does, leaves the key without a copy
/// and wakes those uses, so that one of them loads it.
pub(crate) struct Loading<K: Eq + Hash, T> {
    key: K,
    slots: StdArc<Slots<K, T>>,
    /// The waiters' side of the slot this load placed, which identifies it.
    receiver: watch::Receiver<()>,
    /// Dropped when the load ends, which wakes every waiter.
    sender: Option<watch::Sender<()>>,
}

/// One step of a use: take a copy, load one, or wait for the load that runs.
enum Step<K: Eq + Hash, T> {
    Done(Acquired<K, T>),
    Wait(watch::Receiver<()>),
}

impl<K: Eq + Hash + Clone, T> SharedLoads<K, T> {
    /// The copy of `key`, or the duty to load it when no copy is loaded. Waits while another use
    /// loads it.
    pub(crate) async fn acquire(&self, key: &K) -> Acquired<K, T> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.step(key) {
                Step::Done(acquired) => return acquired,
                Step::Wait(mut receiver) => {
                    // The load's end drops the sender, which ends this wait whatever it left; a
                    // channel that closed already ends it at once.
                    receiver.changed().await.discarded(
                        "the load never sends: its end closes the channel, which is all this \
                         awaits",
                    );
                }
            }
        }
    }

    /// Looks `key` up once, placing a load in its slot when it has no live copy.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a branch's first batch, or a guest's instantiation, takes its key's copy \
                      once and keeps the handle for every later batch",
            key = "one loaded model session or one WASM unit's guest tally on the node",
            bound = "one keyed entry, whose guard ends before any wait"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the key's `Clone` copies a value identity, a model file with its working \
                      memory or a WASM unit, and acquires nothing"
        )
    )]
    fn step(&self, key: &K) -> Step<K, T> {
        match self.slots.entry(key.clone()) {
            Entry::Occupied(mut slot) => match slot.get() {
                Slot::Loading(receiver) => Step::Wait(receiver.clone()),
                Slot::Loaded(copy) => match copy.upgrade() {
                    Some(copy) => Step::Done(Acquired::Loaded(copy)),
                    None => {
                        let (sender, receiver) = watch::channel(());
                        slot.insert(Slot::Loading(receiver.clone()));
                        Step::Done(Acquired::Load(self.loading(key, sender, receiver)))
                    }
                },
            },
            Entry::Vacant(slot) => {
                let (sender, receiver) = watch::channel(());
                slot.insert(Slot::Loading(receiver.clone()));
                Step::Done(Acquired::Load(self.loading(key, sender, receiver)))
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the key's `Clone` copies a value identity, a model file with its working \
                      memory or a WASM unit, and acquires nothing"
        )
    )]
    fn loading(
        &self,
        key: &K,
        sender: watch::Sender<()>,
        receiver: watch::Receiver<()>,
    ) -> Loading<K, T> {
        Loading {
            key: key.clone(),
            slots: StdArc::clone(&self.slots),
            receiver,
            sender: Some(sender),
        }
    }

    /// The live copy of `key`, without loading one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a description reads a unit's live guest tally and loads nothing"
        )
    )]
    pub(crate) fn loaded(&self, key: &K) -> Option<StdArc<Shared<K, T>>> {
        match self.slots.get(key).as_deref() {
            Some(Slot::Loaded(copy)) => copy.upgrade(),
            Some(Slot::Loading(_)) | None => None,
        }
    }
}

impl<K: Eq + Hash + Clone, T> Loading<K, T> {
    /// Publishes `value` as the key's copy and wakes every use that waits for it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the one load of a key publishes its copy once",
            key = "one loaded model session or one WASM unit's guest tally on the node",
            bound = "one keyed insertion, whose guard ends before the waiters wake"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the key's `Clone` copies a value identity, a model file with its working \
                      memory or a WASM unit, and acquires nothing"
        )
    )]
    pub(crate) fn complete(mut self, value: T) -> StdArc<Shared<K, T>> {
        let copy = StdArc::new(Shared {
            value,
            key: self.key.clone(),
            slots: StdArc::downgrade(&self.slots),
        });
        self.slots
            .insert(self.key.clone(), Slot::Loaded(StdArc::downgrade(&copy)));
        // The slot names the copy before the waiters wake, so each of them finds it.
        drop(self.sender.take());
        copy
    }
}

impl<K: Eq + Hash, T> Drop for Loading<K, T> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a load that ended without a copy, failed or withdrawn, removes its own slot \
                      once",
            key = "one loaded model session or one WASM unit's guest tally on the node",
            bound = "one keyed removal; no guard survives the call"
        )
    )]
    fn drop(&mut self) {
        if self.sender.is_some() {
            // The load ended without a copy: its slot goes, unless a later load replaced it, and
            // the waiters wake to load the key themselves.
            self.slots.remove_if(&self.key, |_, slot| match slot {
                Slot::Loading(receiver) => receiver.same_channel(&self.receiver),
                Slot::Loaded(_) => false,
            });
            drop(self.sender.take());
        }
    }
}

impl<K: Eq + Hash, T> Shared<K, T> {
    pub(crate) fn value(&self) -> &T {
        &self.value
    }
}

impl<K: Eq + Hash, T> Drop for Shared<K, T> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the last user of a copy, a branch's end or a guest's, removes the copy's \
                      entry once",
            key = "one loaded model session or one WASM unit's guest tally on the node",
            bound = "one keyed removal; no guard survives the call"
        )
    )]
    fn drop(&mut self) {
        let Some(slots) = self.slots.upgrade() else {
            return;
        };
        let this: *const Self = self;
        // The entry goes only while it still names this copy: a use that found it released may
        // already have placed a new load there.
        slots.remove_if(&self.key, |_, slot| match slot {
            Slot::Loaded(copy) => std::ptr::eq(copy.as_ptr(), this),
            Slot::Loading(_) => false,
        });
    }
}

#[cfg(test)]
mod tests;
