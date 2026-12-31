//! One staging area as its users see it: a wait for room, a promise of room, and a copy kept only
//! while nobody needs its room.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one node's staging area",
        bound = "one synchronous change of the ledger; the guard never crosses an await, and \
                 waiters are woken and copies dropped after it is released",
        reason = "every user of the area asks for room and gives it back through it"
    )
)]

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::pin,
};

use error_stack::{Report, Result};
use meticulous::OptionExt as _;
use nervix_primitives::sync::{Arc, StdArc, StdWeak, blocking::Mutex, oneshot, watch};
use nervix_recovery::Discarded as _;

use crate::{
    RoomRefusal,
    ledger::{Ledger, RequestId},
};

/// The room of one staging area. Clones share the area.
#[derive(Clone)]
pub struct StagingRoom {
    area: Arc<Area>,
}

struct Area {
    state: Mutex<State>,
    /// How many async requests are currently parked waiting for room.
    waiting: watch::Sender<usize>,
}

struct State {
    ledger: Ledger,
    /// Who waits, by what they asked for.
    waiting: BTreeMap<RequestId, oneshot::Sender<()>>,
    /// The copies kept only while nobody needs their room.
    kept: BTreeMap<RequestId, StdWeak<dyn GiveUp>>,
    /// The copies given up and not dropped yet.
    giving_up: VecDeque<StdWeak<dyn GiveUp>>,
    /// Whether a caller is dropping the copies given up. Dropping one gives its room back, which
    /// can give up another: the caller already dropping them takes that one too.
    dropping: bool,
}

/// Something that keeps a copy it can do without.
trait GiveUp: Send + Sync {
    fn give_up(&self);
}

impl State {
    /// Registers whoever waits for the request `id`.
    fn wait_for(&mut self, id: RequestId) -> Registered {
        let (granted, wake) = oneshot::channel();
        self.waiting.insert(id, granted);
        Registered { id, wake }
    }
}

/// A request whose grant wakes `wake`.
struct Registered {
    id: RequestId,
    wake: oneshot::Receiver<()>,
}

impl StagingRoom {
    pub fn new(blocks: NonZeroU64) -> Self {
        Self {
            area: Arc::new(Area {
                state: Mutex::new(State {
                    ledger: Ledger::new(blocks),
                    waiting: BTreeMap::new(),
                    kept: BTreeMap::new(),
                    giving_up: VecDeque::new(),
                    dropping: false,
                }),
                waiting: watch::Sender::new(0),
            }),
        }
    }

    /// How many blocks the whole area has.
    pub fn area(&self) -> u64 {
        self.area.state.lock().ledger.area()
    }

    /// Subscribes to how many requests are currently parked waiting for room.
    pub fn waiters(&self) -> watch::Receiver<usize> {
        self.area.waiting.subscribe()
    }

    /// Waits for `blocks` for one file. The caller holds no other room, and nothing that a file
    /// already written needs to end.
    ///
    /// Dropping the wait withdraws it.
    pub async fn file(&self, blocks: NonZeroU64) -> Result<HeldRoom, RoomRefusal> {
        let request = Area::ask(&self.area, |ledger| ledger.request_file(blocks))?;
        Ok(HeldRoom {
            given: request.given().await,
        })
    }

    /// Takes `blocks` for one file if they are there now, once the copies nobody needs are dropped.
    pub fn file_now(&self, blocks: NonZeroU64) -> Result<Option<HeldRoom>, RoomRefusal> {
        let request = Area::ask(&self.area, |ledger| ledger.request_file(blocks))?;
        Ok(request.given_now().map(|given| HeldRoom { given }))
    }

    /// Waits for a promise of the `blocks` one operation needs in all. The caller holds no other
    /// room of this area.
    ///
    /// Dropping the wait withdraws it.
    pub async fn claim(&self, blocks: NonZeroU64) -> Result<RoomClaim, RoomRefusal> {
        let request = Area::ask(&self.area, |ledger| ledger.request_claim(blocks))?;
        Ok(RoomClaim {
            given: request.given().await,
        })
    }

    /// Takes a promise of `blocks` if the area can make it now.
    pub fn claim_now(&self, blocks: NonZeroU64) -> Result<Option<RoomClaim>, RoomRefusal> {
        let request = Area::ask(&self.area, |ledger| ledger.request_claim(blocks))?;
        Ok(request.given_now().map(|given| RoomClaim { given }))
    }
}

impl fmt::Debug for StagingRoom {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StagingRoom")
            .field("area", &self.area())
            .finish_non_exhaustive()
    }
}

impl Area {
    /// Changes the ledger, then wakes whoever that gave room and drops the copies it gave up.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "this module supplies the synchronous change of the ledger; \
                                   local callback bodies remain analyzed")
    )]
    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let mut state = self.state.lock();
        let changed = change(&mut state);
        let decided = state.ledger.settle();
        let mut woken = Vec::with_capacity(decided.granted.len());
        for id in decided.granted {
            woken.extend(state.waiting.remove(&id));
        }
        for id in decided.given_up {
            let copy = state.kept.remove(&id);
            state.giving_up.extend(copy);
        }
        let drops_copies = !state.dropping && !state.giving_up.is_empty();
        state.dropping |= drops_copies;
        drop(state);
        for waiter in woken {
            waiter
                .send(())
                .discarded("a waiter that left gives back what it was just given");
        }
        if drops_copies {
            Dropping::begin(self).run();
        }
        changed
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "this module supplies the synchronous request to the ledger; local callback \
                      bodies remain analyzed"
        )
    )]
    fn ask(
        area: &Arc<Self>,
        request: impl FnOnce(&mut Ledger) -> Result<RequestId, RoomRefusal>,
    ) -> Result<Waiting, RoomRefusal> {
        let registered = area.change(|state| {
            let id = request(&mut state.ledger)?;
            Ok::<Registered, Report<RoomRefusal>>(state.wait_for(id))
        })?;
        Ok(Waiting::of(area, registered))
    }
}

/// The turn of the one caller that drops the copies given up.
struct Dropping<'a> {
    area: &'a Area,
    ended: bool,
}

impl<'a> Dropping<'a> {
    fn begin(area: &'a Area) -> Self {
        Self { area, ended: false }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "drops one copy its owner can do without, outside the area's lock; giving \
                      its room back is one more bounded change of the ledger"
        )
    )]
    fn run(mut self) {
        while let Some(copy) = self.next() {
            // A copy that is gone already gave its room back.
            if let Some(copy) = copy.upgrade() {
                copy.give_up();
            }
        }
    }

    /// The next copy to drop. The turn ends in the same change that finds none, so a copy given up
    /// after it finds nobody dropping copies and is dropped by whoever gave it up.
    fn next(&mut self) -> Option<StdWeak<dyn GiveUp>> {
        let mut state = self.area.state.lock();
        let copy = state.giving_up.pop_front();
        if copy.is_none() {
            state.dropping = false;
            self.ended = true;
        }
        copy
    }
}

impl Drop for Dropping<'_> {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        // Dropping a copy panicked: the next change of the area drops what is left.
        self.area.state.lock().dropping = false;
    }
}

/// One request, from the moment it is made until its holder drops it: it stops waiting then, or
/// gives back what it was given.
struct Asked {
    area: Arc<Area>,
    id: RequestId,
}

impl Drop for Asked {
    fn drop(&mut self) {
        self.area.change(|state| {
            state.waiting.remove(&self.id);
            state.kept.remove(&self.id);
            state.ledger.end(self.id);
        });
    }
}

struct Waiting {
    asked: Asked,
    wake: oneshot::Receiver<()>,
}

impl Waiting {
    fn of(area: &Arc<Area>, registered: Registered) -> Self {
        Self {
            asked: Asked {
                area: area.clone(),
                id: registered.id,
            },
            wake: registered.wake,
        }
    }

    async fn given(self) -> Asked {
        let Self { asked, wake } = self;
        let mut wake = pin!(wake);
        let mut guard = None::<WaitingGuard<'_>>;
        let result = poll_fn(|context| {
            let polled = wake.as_mut().poll(context);
            if polled.is_pending() && guard.is_none() {
                guard = Some(WaitingGuard::begin(&asked.area.waiting));
            }
            polled
        })
        .await;
        drop(guard);
        result.discarded("the area wakes each request it grants, and outlives the requests");
        asked
    }

    fn given_now(self) -> Option<Asked> {
        let waits = self.asked.area.state.lock().ledger.waits(self.asked.id);
        if waits {
            return None;
        }
        Some(self.asked)
    }
}

/// Counts one parked wait for staging room from its first pending poll until it wakes or is
/// dropped.
struct WaitingGuard<'a> {
    waiting: &'a watch::Sender<usize>,
}

impl<'a> WaitingGuard<'a> {
    fn begin(waiting: &'a watch::Sender<usize>) -> Self {
        waiting.send_modify(|count| {
            *count = count.checked_add(1).assured(
                "each waiting request is a live future, and no node holds usize::MAX of them",
            );
        });
        Self { waiting }
    }
}

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        self.waiting.send_modify(|count| {
            *count = count
                .checked_sub(1)
                .assured("this wait added itself to the count when it began");
        });
    }
}

/// The room of one file. Dropping it gives the room back, so its holder drops the file first.
pub struct HeldRoom {
    given: Asked,
}

impl HeldRoom {
    pub fn blocks(&self) -> u64 {
        let state = self.given.area.state.lock();
        state.ledger.held(self.given.id)
    }

    /// Gives back what is held above `blocks`.
    pub fn shrink_to(&self, blocks: NonZeroU64) {
        self.given
            .area
            .change(|state| state.ledger.shrink_file(self.given.id, blocks));
    }
}

impl fmt::Debug for HeldRoom {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HeldRoom")
            .field("blocks", &self.blocks())
            .finish()
    }
}

/// The room one operation was promised. It turns the promise into held room as it writes. Dropping
/// it withdraws the promise except for what its files hold, which they give back as they end.
pub struct RoomClaim {
    given: Asked,
}

impl RoomClaim {
    /// Everything the operation was promised.
    pub fn promised(&self) -> u64 {
        let state = self.given.area.state.lock();
        state.ledger.promised(self.given.id)
    }

    /// What the operation was promised and does not hold.
    pub fn left(&self) -> u64 {
        let state = self.given.area.state.lock();
        state.ledger.left(self.given.id)
    }

    /// Waits until the files that borrowed this claim's room gave `blocks` of it back, and holds
    /// them for one file. The caller holds nothing those files need to end.
    ///
    /// Dropping the wait withdraws it.
    pub async fn hold(&self, blocks: NonZeroU64) -> Result<HeldRoom, RoomRefusal> {
        let request = Area::ask(&self.given.area, |ledger| {
            ledger.request_hold(self.given.id, blocks)
        })?;
        Ok(HeldRoom {
            given: request.given().await,
        })
    }

    /// Waits until the files that borrowed this claim's room gave all of it back, and keeps it free
    /// from then on, with what the operation's own files give back. The operation then holds it at
    /// once, so it can write while it holds something that others wait for. The caller holds nothing
    /// those files need to end.
    ///
    /// A promise raised afterwards is not kept free until the claim is called in again. Dropping the
    /// wait withdraws it.
    pub async fn call_in(&self) {
        let registered = self.given.area.change(|state| {
            let id = state.ledger.request_call_in(self.given.id);
            state.wait_for(id)
        });
        Waiting::of(&self.given.area, registered).given().await;
    }

    /// Lends the room this claim keeps free to files again.
    pub fn lend(&self) {
        self.given
            .area
            .change(|state| state.ledger.lend(self.given.id));
    }

    /// Holds `blocks` of the claim's room for one file if no other file is using them now.
    pub fn hold_now(&self, blocks: NonZeroU64) -> Result<Option<HeldRoom>, RoomRefusal> {
        let request = Area::ask(&self.given.area, |ledger| {
            ledger.request_hold(self.given.id, blocks)
        })?;
        Ok(request.given_now().map(|given| HeldRoom { given }))
    }

    /// Holds `blocks` for one more file of this operation if the area has them now: what the claim
    /// has left first, and the rest by a higher promise, which passes over nobody who waits.
    pub fn hold_more_now(&self, blocks: NonZeroU64) -> Option<HeldRoom> {
        let raised = self
            .given
            .area
            .change(|state| state.ledger.raise_to_hold_now(self.given.id, blocks.get()))?;
        if let Ok(Some(added)) = self.hold_now(blocks) {
            return Some(added);
        }
        // Files are using the room. Nothing waits for them here, so the promise is what it was.
        self.given
            .area
            .change(|state| state.ledger.lower_claim(self.given.id, raised));
        None
    }

    /// Adds `more` blocks to `room`, which holds room of this claim, if [`Self::hold_more_now`]
    /// finds them. Returns whether it did.
    pub fn grow_now(&self, room: &HeldRoom, more: NonZeroU64) -> bool {
        let Some(added) = self.hold_more_now(more) else {
            return false;
        };
        self.join(room, &added.given);
        true
    }

    /// Holds `blocks` for one more file of this operation: what the claim has left first, and the
    /// rest by a higher promise. Nothing is held if the area cannot make that promise now without
    /// passing over anyone who waits. Once it is made, this waits until the files that borrowed the
    /// claim's room gave it back, so the caller holds nothing those files need to end.
    ///
    /// Dropping the wait withdraws it.
    pub async fn hold_more(&self, blocks: NonZeroU64) -> Option<HeldRoom> {
        let registered = self.given.area.change(|state| {
            let id = state.ledger.request_more(self.given.id, blocks)?;
            Some(state.wait_for(id))
        })?;
        let given = Waiting::of(&self.given.area, registered).given().await;
        Some(HeldRoom { given })
    }

    /// Adds `more` blocks to `room`, which holds room of this claim, once [`Self::hold_more`] was
    /// given them. Returns whether the area could promise them.
    pub async fn grow(&self, room: &HeldRoom, more: NonZeroU64) -> bool {
        let Some(added) = self.hold_more(more).await else {
            return false;
        };
        self.join(room, &added.given);
        true
    }

    /// Makes the room `added` was given part of `room`.
    fn join(&self, room: &HeldRoom, added: &Asked) {
        self.given
            .area
            .change(|state| state.ledger.join(room.given.id, added.id));
    }
}

impl fmt::Debug for RoomClaim {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RoomClaim")
            .field("promised", &self.promised())
            .field("left", &self.left())
            .finish()
    }
}

/// A copy its owner can do without: it is dropped as soon as somebody needs its room.
pub struct KeptRoom<T> {
    copy: StdArc<Kept<T>>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one kept copy",
        bound = "one clone or one take of a handle; the copy itself is dropped after the guard",
        reason = "whoever needs the room takes the copy from its owner"
    )
)]
struct Kept<T> {
    value: Mutex<Option<T>>,
}

impl<T: Send> GiveUp for Kept<T> {
    fn give_up(&self) {
        let value = self.value.lock().take();
        drop(value);
    }
}

impl<T: Clone + Send + 'static> KeptRoom<T> {
    /// Keeps `copy`, which owns `room` and gives it back once its last handle is dropped, until
    /// somebody needs that room.
    pub fn keep(copy: T, room: &HeldRoom) -> Self {
        let kept = StdArc::new(Kept {
            value: Mutex::new(Some(copy)),
        });
        let weak: StdWeak<Kept<T>> = StdArc::downgrade(&kept);
        let weak: StdWeak<dyn GiveUp> = weak;
        room.given.area.change(|state| {
            state.kept.insert(room.given.id, weak);
            state.ledger.keep(room.given.id);
        });
        Self { copy: kept }
    }

    /// The copy, unless somebody needed its room.
    pub fn get(&self) -> Option<T> {
        self.copy.value.lock().clone()
    }
}

impl<T> fmt::Debug for KeptRoom<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeptRoom")
            .field("given_up", &self.copy.value.lock().is_none())
            .finish()
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "room/tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "room/shuttle_checks.rs"]
mod shuttle_checks;
