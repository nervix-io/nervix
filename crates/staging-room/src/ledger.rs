//! Whom a staging area gives room next.
//!
//! Every decision here is synchronous arithmetic over what is held, promised and waited for. The
//! room around it takes the lock, wakes whoever was given room and drops the copies given up.

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    ops::Bound::{Excluded, Unbounded},
};

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};

use crate::RoomRefusal;

mod totals;
use totals::Totals;

/// One request for room. Requests are numbered in the order they arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct RequestId(u64);

/// What one file holds.
#[derive(Debug, Clone, Copy)]
struct File {
    blocks: u64,
    /// The claim the room comes from, if any.
    claim: Option<RequestId>,
    keeping: Keeping,
}

/// Whether anyone still needs a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keeping {
    /// Its holder needs it.
    Needed,
    /// It is kept only while nobody waits for its room, since the change numbered here.
    Kept(u64),
    /// It was given up, and holds its room until whoever still reads it ends.
    GivenUp,
}

/// What one operation was promised.
#[derive(Debug, Clone, Copy)]
struct Claim {
    promised: u64,
    /// What the claim's files hold of it.
    held: u64,
    /// What the claim waits to hold of it.
    asked: u64,
    /// What nobody else is given of the part its files do not hold. The rest is lent to files.
    free: u64,
    /// Whether the claim keeps free what its files give back.
    called_in: bool,
    /// Whether the operation has ended. A claim that ended promises only what its files hold.
    ended: bool,
}

impl Claim {
    fn used(&self) -> u64 {
        self.held
            .checked_add(self.asked)
            .assured("a claim asks to hold no more than it has left")
    }

    fn left(&self) -> u64 {
        self.promised
            .checked_sub(self.used())
            .assured("a claim's files hold and ask for no more than it was promised")
    }

    /// What the claim was promised and its files do not hold, asked for or not.
    fn unheld(&self) -> u64 {
        self.promised
            .checked_sub(self.held)
            .assured("a claim's files hold no more than it was promised")
    }

    /// What `blocks` for one of the claim's files take of the area beside what it keeps free.
    fn beyond_free(&self, blocks: u64) -> u64 {
        blocks
            .checked_sub(self.free.min(blocks))
            .assured("the smaller of two sizes is no larger than either")
    }
}

/// What a claim waits for of the room it was promised.
#[derive(Debug, Clone, Copy)]
enum Hold {
    /// `blocks` of it for one file.
    File { claim: RequestId, blocks: u64 },
    /// That all of it no file holds is kept free for the claim.
    CallIn { claim: RequestId },
}

/// The open claim's request for the rest of what its operation needs.
#[derive(Debug, Clone, Copy)]
struct Raise {
    id: RequestId,
    claim: RequestId,
    blocks: u64,
}

/// Whether an operation knows all the room it needs when it claims it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Knowledge {
    /// The claim is everything the operation needs.
    Whole,
    /// The operation learns the rest from what it is about to write.
    Partial,
}

/// A request for a promise.
#[derive(Debug, Clone, Copy)]
struct Wanted {
    blocks: u64,
    knowledge: Knowledge,
}

/// What a change of the ledger decided about the requests that waited.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Decided {
    /// The requests that were given their room.
    pub(crate) granted: Vec<RequestId>,
    /// The kept copies whose room somebody needs.
    pub(crate) given_up: Vec<RequestId>,
}

/// The room of one staging area.
///
/// After every change [`Self::settle`] gives room to the requests that can have it, in this order.
///
/// 1. What claims were promised and now need, or want kept free. Nothing but files can be using it,
///    and no file is given room before it. What a claim keeps free already is its own at once.
/// 2. Files, in the order they arrived. A file that will fit once the files before it end is waited
///    for, so later and smaller ones cannot keep it out. One that needs a claim to end first is
///    passed over, because that can take as long as an operation lasts.
/// 3. The rest of the open claim, the one whose operation did not know all it needs when it began.
///    There is one open claim at a time, because it waits for more while it holds room: every other
///    claim is whole and ends without needing more, so the open one's turn always comes.
/// 4. New claims, in the order they arrived, as long as the area could keep every promise at once
///    and still hold any file that waited longer.
#[derive(Debug)]
pub(crate) struct Ledger {
    totals: Totals,
    /// The number the next request or the next kept copy takes.
    next: u64,
    files: BTreeMap<RequestId, File>,
    claims: BTreeMap<RequestId, Claim>,
    /// The claim whose operation does not know yet all the room it needs.
    open: Option<RequestId>,
    waiting_holds: BTreeMap<RequestId, Hold>,
    waiting_files: BTreeMap<RequestId, u64>,
    waiting_raise: Option<Raise>,
    waiting_claims: BTreeMap<RequestId, Wanted>,
    /// The requests given room a claim keeps free, which nothing has to be settled for.
    given: Vec<RequestId>,
    /// The kept copies, the one kept longest first.
    kept: BTreeMap<u64, RequestId>,
}

impl Ledger {
    pub(crate) fn new(area: NonZeroU64) -> Self {
        Self {
            totals: Totals::of(area),
            next: 0,
            files: BTreeMap::new(),
            claims: BTreeMap::new(),
            open: None,
            waiting_holds: BTreeMap::new(),
            waiting_files: BTreeMap::new(),
            waiting_raise: None,
            waiting_claims: BTreeMap::new(),
            given: Vec::new(),
            kept: BTreeMap::new(),
        }
    }

    fn number(&mut self) -> u64 {
        let number = self.next;
        self.next = number
            .checked_add(1)
            .assured("a node cannot make u64::MAX requests for staging room");
        number
    }

    pub(crate) fn area(&self) -> u64 {
        self.totals.area()
    }

    fn within_area(&self, blocks: u64) -> Result<(), RoomRefusal> {
        let area = self.totals.area();
        if blocks > area {
            return Err(Report::new(RoomRefusal::LargerThanArea {
                asked: blocks,
                area,
            }));
        }
        Ok(())
    }

    fn claim(&self, id: RequestId) -> &Claim {
        self.claims
            .get(&id)
            .assured("an operation asks only of a claim it was granted and still keeps")
    }

    fn claim_mut(&mut self, id: RequestId) -> &mut Claim {
        self.claims
            .get_mut(&id)
            .assured("a claim outlives its files and what it waits to hold")
    }

    /// Asks for `blocks` for one file.
    pub(crate) fn request_file(&mut self, blocks: NonZeroU64) -> Result<RequestId, RoomRefusal> {
        self.within_area(blocks.get())?;
        let id = RequestId(self.number());
        self.waiting_files.insert(id, blocks.get());
        Ok(id)
    }

    /// Asks for a promise of `blocks` for one operation.
    pub(crate) fn request_claim(
        &mut self,
        blocks: NonZeroU64,
        knowledge: Knowledge,
    ) -> Result<RequestId, RoomRefusal> {
        self.within_area(blocks.get())?;
        let id = RequestId(self.number());
        self.waiting_claims.insert(
            id,
            Wanted {
                blocks: blocks.get(),
                knowledge,
            },
        );
        Ok(id)
    }

    /// Asks to hold `blocks` of what the granted `claim` was promised. A claim that keeps them free
    /// is given them at once, whoever waits.
    pub(crate) fn request_hold(
        &mut self,
        claim: RequestId,
        blocks: NonZeroU64,
    ) -> Result<RequestId, RoomRefusal> {
        let asking = *self.claim(claim);
        let blocks = blocks.get();
        if blocks > asking.left() {
            return Err(Report::new(RoomRefusal::BeyondClaim {
                asked: blocks,
                left: asking.left(),
            }));
        }
        let id = RequestId(self.number());
        if asking.beyond_free(blocks) == 0 {
            self.hold_of_claim(id, claim, blocks);
            self.given.push(id);
            return Ok(id);
        }
        let asking = self.claim_mut(claim);
        asking.asked = asking
            .asked
            .checked_add(blocks)
            .assured("a claim asks to hold no more than it has left");
        self.waiting_holds.insert(id, Hold::File { claim, blocks });
        Ok(id)
    }

    /// Asks that all the granted `claim` was promised and no file of it holds is kept free for it.
    pub(crate) fn request_call_in(&mut self, claim: RequestId) -> RequestId {
        let id = RequestId(self.number());
        self.waiting_holds.insert(id, Hold::CallIn { claim });
        id
    }

    /// Lends what the granted claim `id` keeps free to files again.
    pub(crate) fn lend(&mut self, id: RequestId) {
        let claim = self.claim_mut(id);
        claim.called_in = false;
        self.keep_free_at_most(id, 0);
    }

    /// Lowers what the claim `id` keeps free to `blocks`, if it keeps more.
    fn keep_free_at_most(&mut self, id: RequestId, blocks: u64) {
        let claim = self.claim_mut(id);
        let Some(excess) = claim.free.checked_sub(blocks) else {
            return;
        };
        claim.free = blocks;
        self.totals.release(excess);
    }

    /// Asks for the `blocks` that complete the granted `claim`, whose operation now knows all it
    /// needs.
    pub(crate) fn request_rest(
        &mut self,
        claim: RequestId,
        blocks: u64,
    ) -> Result<RequestId, RoomRefusal> {
        let Some(whole) = self.claim(claim).promised.checked_add(blocks) else {
            // No area has as many blocks as this sum, which has no number of its own.
            return Err(Report::new(RoomRefusal::LargerThanArea {
                asked: u64::MAX,
                area: self.totals.area(),
            }));
        };
        self.within_area(whole)?;
        let id = RequestId(self.number());
        self.waiting_raise = Some(Raise { id, claim, blocks });
        Ok(id)
    }

    /// What `claim` was promised and neither holds nor asks to hold.
    pub(crate) fn left(&self, claim: RequestId) -> u64 {
        self.claim(claim).left()
    }

    /// What the granted `claim` is promised.
    pub(crate) fn promised(&self, claim: RequestId) -> u64 {
        self.claim(claim).promised
    }

    /// What the granted file `id` holds.
    pub(crate) fn held(&self, id: RequestId) -> u64 {
        let file = self
            .files
            .get(&id)
            .assured("a file's room is read while its holder keeps it");
        file.blocks
    }

    /// Whether `id` still waits for what it asked.
    pub(crate) fn waits(&self, id: RequestId) -> bool {
        self.waiting_files.contains_key(&id)
            || self.waiting_holds.contains_key(&id)
            || self.waiting_claims.contains_key(&id)
            || matches!(self.waiting_raise, Some(raise) if raise.id == id)
    }

    /// Ends the request `id`: it stops waiting, or gives back what it was given.
    pub(crate) fn end(&mut self, id: RequestId) {
        if let Some(file) = self.files.remove(&id) {
            if let Keeping::Kept(since) = file.keeping {
                self.kept.remove(&since);
            }
            self.give_back(file, file.blocks);
            return;
        }
        if let Some(claim) = self.claims.get_mut(&id) {
            claim.ended = true;
            if self.open == Some(id) {
                self.open = None;
            }
            self.lend(id);
            self.trim_ended(id);
            return;
        }
        if let Some(hold) = self.waiting_holds.remove(&id) {
            let Hold::File { claim: of, blocks } = hold else {
                return;
            };
            let claim = self.claim_mut(of);
            claim.asked = claim
                .asked
                .checked_sub(blocks)
                .assured("a claim counts what each of its requests asks for");
            self.trim_ended(of);
            return;
        }
        if matches!(self.waiting_raise, Some(raise) if raise.id == id) {
            self.waiting_raise = None;
            return;
        }
        self.waiting_files.remove(&id);
        self.waiting_claims.remove(&id);
    }

    /// Takes `blocks` that `file` held back into the area, or into the claim they came from.
    fn give_back(&mut self, file: File, blocks: u64) {
        let Some(id) = file.claim else {
            self.totals.release(blocks);
            match file.keeping {
                Keeping::Needed => {}
                Keeping::Kept(_) => self.totals.no_longer_kept(blocks),
                Keeping::GivenUp => self.totals.left(blocks),
            }
            return;
        };
        let claim = self.claim_mut(id);
        claim.held = claim
            .held
            .checked_sub(blocks)
            .assured("a claim counts what each of its files holds");
        if claim.called_in {
            claim.free = claim
                .free
                .checked_add(blocks)
                .assured("a claim keeps free no more than it was promised");
            return;
        }
        self.totals.release(blocks);
        self.trim_ended(id);
    }

    /// Withdraws what the claim `id` no longer needs, if its operation has ended.
    fn trim_ended(&mut self, id: RequestId) {
        let claim = self.claim_mut(id);
        if !claim.ended {
            return;
        }
        let unused = claim.left();
        claim.promised = claim.used();
        let empty = claim.promised == 0;
        self.totals.withdraw_promise(unused);
        if empty {
            self.claims.remove(&id);
        }
    }

    /// Lowers what the granted file `id` holds to `blocks`, if it holds more.
    pub(crate) fn shrink_file(&mut self, id: RequestId, blocks: NonZeroU64) {
        let file = self
            .files
            .get_mut(&id)
            .assured("a file is shrunk while its holder keeps it");
        let before = *file;
        let Some(excess) = before.blocks.checked_sub(blocks.get()) else {
            return;
        };
        file.blocks = blocks.get();
        self.give_back(before, excess);
    }

    /// Lowers what the granted claim `id` is promised to `blocks`, but never below what its files
    /// hold and it asks to hold.
    pub(crate) fn shrink_claim(&mut self, id: RequestId, blocks: u64) {
        let claim = self.claim_mut(id);
        let kept = blocks.max(claim.used());
        let Some(excess) = claim.promised.checked_sub(kept) else {
            return;
        };
        claim.promised = kept;
        let unheld = claim.unheld();
        self.keep_free_at_most(id, unheld);
        self.totals.withdraw_promise(excess);
    }

    /// Takes back up to `blocks` of what the granted claim `id` was promised and has left.
    pub(crate) fn lower_claim(&mut self, id: RequestId, blocks: u64) {
        let claim = self.claim_mut(id);
        let withdrawn = blocks.min(claim.left());
        claim.promised = claim
            .promised
            .checked_sub(withdrawn)
            .assured("what a claim has left is part of its promise");
        let unheld = claim.unheld();
        self.keep_free_at_most(id, unheld);
        self.totals.withdraw_promise(withdrawn);
    }

    /// Promises the granted claim `id` `more` blocks now, unless that would pass over a claim that
    /// waits or keep out a file that waits. Returns whether it did.
    pub(crate) fn raise_now(&mut self, id: RequestId, more: u64) -> bool {
        if self.waiting_raise.is_some() || !self.waiting_claims.is_empty() {
            return false;
        }
        let longest_file = self.waiting_files.values().copied().max();
        if !self.totals.can_promise(more, longest_file.unwrap_or(0)) {
            return false;
        }
        self.raise(id, more);
        true
    }

    /// Promises the granted claim `id` what it lacks to hold `blocks` more, as [`Self::raise_now`]
    /// does. Returns how much that was, or nothing if the area cannot promise it now.
    pub(crate) fn raise_to_hold_now(&mut self, id: RequestId, blocks: u64) -> Option<u64> {
        let lacking = match blocks.checked_sub(self.claim(id).left()) {
            Some(lacking) if lacking > 0 => lacking,
            _ => return Some(0),
        };
        if !self.raise_now(id, lacking) {
            return None;
        }
        Some(lacking)
    }

    /// Asks to hold `blocks` more for the granted claim `id`, which is promised what it lacks as
    /// [`Self::raise_now`] does. Nothing is asked if the area cannot promise it now.
    pub(crate) fn request_more(&mut self, id: RequestId, blocks: NonZeroU64) -> Option<RequestId> {
        self.raise_to_hold_now(id, blocks.get())?;
        let request = self
            .request_hold(id, blocks)
            .assured("the claim was just promised what it lacked");
        Some(request)
    }

    fn raise(&mut self, id: RequestId, more: u64) {
        let claim = self.claim_mut(id);
        claim.promised = claim
            .promised
            .checked_add(more)
            .assured("a claim is promised no more than the area has");
        self.totals.promise(more);
    }

    /// The operation of the granted claim `id` needs no more than it was promised.
    pub(crate) fn complete(&mut self, id: RequestId) {
        if self.open == Some(id) {
            self.open = None;
        }
    }

    /// Joins the room of the granted file `from` to the granted file `into`, both of one claim.
    pub(crate) fn join(&mut self, into: RequestId, from: RequestId) {
        let joined = self
            .files
            .remove(&from)
            .assured("only room that was given is joined to a file");
        let file = self
            .files
            .get_mut(&into)
            .assured("a file grows while its holder keeps it");
        file.blocks = file
            .blocks
            .checked_add(joined.blocks)
            .assured("two files hold no more than the area has");
    }

    /// Keeps the granted file `id` only while nobody needs its room.
    pub(crate) fn keep(&mut self, id: RequestId) {
        let since = self.number();
        let file = self
            .files
            .get_mut(&id)
            .assured("a copy is kept while whoever wrote it still holds it");
        if file.keeping != Keeping::Needed || file.claim.is_some() {
            return;
        }
        file.keeping = Keeping::Kept(since);
        self.totals.kept(file.blocks);
        self.kept.insert(since, id);
    }

    /// Gives up kept copies, the oldest first, until what they leave has room for `blocks`.
    fn give_up_for(&mut self, blocks: u64, decided: &mut Decided) {
        while self.totals.needs_a_kept_copy(blocks) {
            let (_, id) = self
                .kept
                .pop_first()
                .assured("the area counts what the kept copies hold");
            let file = self
                .files
                .get_mut(&id)
                .assured("a kept copy holds its room until it is given up");
            file.keeping = Keeping::GivenUp;
            self.totals.gave_up(file.blocks);
            decided.given_up.push(id);
        }
    }

    /// Gives room to every waiting request that can have it now.
    pub(crate) fn settle(&mut self) -> Decided {
        let mut decided = Decided {
            granted: std::mem::take(&mut self.given),
            given_up: Vec::new(),
        };
        let holds_wait = self.settle_holds(&mut decided);
        if !holds_wait {
            self.settle_files(&mut decided);
        }
        let rest_waits = self.settle_rest(&mut decided);
        if !rest_waits {
            self.settle_claims(&mut decided);
        }
        decided
    }

    /// Gives claims the room they were promised and need now. Returns whether one still waits for
    /// the files that borrowed it.
    fn settle_holds(&mut self, decided: &mut Decided) -> bool {
        while let Some((id, hold)) = self.waiting_holds.first_key_value() {
            let (id, hold) = (*id, *hold);
            let lacking = match hold {
                Hold::File { claim, blocks } => self.claim(claim).beyond_free(blocks),
                Hold::CallIn { claim } => {
                    let claim = self.claim(claim);
                    claim.beyond_free(claim.unheld())
                }
            };
            if !self.totals.fits(lacking) {
                self.give_up_for(lacking, decided);
                return true;
            }
            self.waiting_holds.remove(&id);
            match hold {
                Hold::File { claim, blocks } => {
                    let asking = self.claim_mut(claim);
                    asking.asked = asking
                        .asked
                        .checked_sub(blocks)
                        .assured("a claim counts what each of its requests asks for");
                    self.hold_of_claim(id, claim, blocks);
                }
                Hold::CallIn { claim } => {
                    let called = self.claim_mut(claim);
                    called.called_in = true;
                    called.free = called.unheld();
                    self.totals.hold(lacking);
                }
            }
            decided.granted.push(id);
        }
        false
    }

    /// Gives `blocks` of what `claim` was promised to the file `id`: what the claim keeps free
    /// first, and the rest from the area, which has it.
    fn hold_of_claim(&mut self, id: RequestId, claim: RequestId, blocks: u64) {
        let holding = self.claim_mut(claim);
        let lacking = holding.beyond_free(blocks);
        let freed = blocks
            .checked_sub(lacking)
            .assured("a file lacks no more than it needs");
        holding.free = holding
            .free
            .checked_sub(freed)
            .assured("a file takes no more than its claim keeps free");
        holding.held = holding
            .held
            .checked_add(blocks)
            .assured("a claim's files hold no more than it was promised");
        self.totals.hold(lacking);
        self.files.insert(
            id,
            File {
                blocks,
                claim: Some(claim),
                keeping: Keeping::Needed,
            },
        );
    }

    fn settle_files(&mut self, decided: &mut Decided) {
        let mut after = None;
        while let Some(waiting) = self.next_waiting_file(after) {
            after = Some(waiting.id);
            if self.totals.fits(waiting.blocks) {
                self.waiting_files.remove(&waiting.id);
                self.totals.hold(waiting.blocks);
                self.files.insert(
                    waiting.id,
                    File {
                        blocks: waiting.blocks,
                        claim: None,
                        keeping: Keeping::Needed,
                    },
                );
                decided.granted.push(waiting.id);
                continue;
            }
            if self.totals.fits_without_kept(waiting.blocks) {
                self.give_up_for(waiting.blocks, decided);
                return;
            }
            if self.totals.certain(waiting.blocks) {
                return;
            }
        }
    }

    fn next_waiting_file(&self, after: Option<RequestId>) -> Option<WaitingFile> {
        let next = match after {
            Some(after) => self
                .waiting_files
                .range((Excluded(after), Unbounded))
                .next(),
            None => self.waiting_files.first_key_value(),
        };
        let (id, blocks) = next?;
        Some(WaitingFile {
            id: *id,
            blocks: *blocks,
        })
    }

    /// Completes the open claim, if the area can promise the rest of it. Returns whether it still
    /// waits.
    ///
    /// A file that waits does not hold this back: it may itself be waiting for the open claim to
    /// end.
    fn settle_rest(&mut self, decided: &mut Decided) -> bool {
        let Some(raise) = self.waiting_raise else {
            return false;
        };
        if !self.totals.can_promise(raise.blocks, 0) {
            return true;
        }
        self.waiting_raise = None;
        self.raise(raise.claim, raise.blocks);
        self.complete(raise.claim);
        decided.granted.push(raise.id);
        false
    }

    fn settle_claims(&mut self, decided: &mut Decided) {
        while let Some((id, wanted)) = self.waiting_claims.first_key_value() {
            let (id, wanted) = (*id, *wanted);
            if wanted.knowledge == Knowledge::Partial && self.open.is_some() {
                return;
            }
            let longest_file = self
                .waiting_files
                .range(..id)
                .map(|(_, blocks)| *blocks)
                .max();
            if !self
                .totals
                .can_promise(wanted.blocks, longest_file.unwrap_or(0))
            {
                return;
            }
            self.waiting_claims.remove(&id);
            self.totals.promise(wanted.blocks);
            self.claims.insert(
                id,
                Claim {
                    promised: wanted.blocks,
                    held: 0,
                    asked: 0,
                    free: 0,
                    called_in: false,
                    ended: false,
                },
            );
            if wanted.knowledge == Knowledge::Partial {
                self.open = Some(id);
            }
            decided.granted.push(id);
        }
    }
}

/// A file that waits for its room.
#[derive(Debug, Clone, Copy)]
struct WaitingFile {
    id: RequestId,
    blocks: u64,
}

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ledger/tests.rs"]
mod tests;
