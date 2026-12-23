//! The order in which an area gives its room.
//!
//! Layer: test harness.
//! - **Owns.** Examples of each rule, and generated histories that never stand still.
//! - **Depends on.** The production ledger.
//! - **Must not know.** Files, or how a waiter is woken.

use std::{collections::BTreeMap, num::NonZeroU64};

use bolero::{TypeGenerator, check};
use meticulous::{OptionExt as _, ResultExt as _};

use super::{Decided, Keeping, Knowledge, Ledger, RequestId};
use crate::RoomRefusal;

fn blocks(count: u64) -> NonZeroU64 {
    NonZeroU64::new(count).assured("the test names a positive size")
}

fn area(count: u64) -> Ledger {
    Ledger::new(blocks(count))
}

fn file(ledger: &mut Ledger, count: u64) -> RequestId {
    ledger
        .request_file(blocks(count))
        .assured("the file fits the area")
}

fn claim(ledger: &mut Ledger, count: u64) -> RequestId {
    ledger
        .request_claim(blocks(count), Knowledge::Whole)
        .assured("the claim fits the area")
}

fn open_claim(ledger: &mut Ledger, count: u64) -> RequestId {
    ledger
        .request_claim(blocks(count), Knowledge::Partial)
        .assured("the claim fits the area")
}

fn hold(ledger: &mut Ledger, claim: RequestId, count: u64) -> RequestId {
    ledger
        .request_hold(claim, blocks(count))
        .assured("the claim has the room left")
}

fn granted(decided: &Decided, expected: &[RequestId]) {
    assert_eq!(decided.granted, expected, "the requests given room");
}

#[test]
fn a_file_waits_until_the_room_it_needs_is_given_back() {
    let mut ledger = area(4);
    let first = file(&mut ledger, 3);
    granted(&ledger.settle(), &[first]);
    let second = file(&mut ledger, 2);
    granted(&ledger.settle(), &[]);
    assert!(ledger.waits(second));
    ledger.end(first);
    granted(&ledger.settle(), &[second]);
    assert_eq!(ledger.held(second), 2);
}

#[test]
fn a_smaller_file_does_not_overtake_one_that_will_fit() {
    let mut ledger = area(4);
    let first = file(&mut ledger, 3);
    granted(&ledger.settle(), &[first]);
    let large = file(&mut ledger, 4);
    let small = file(&mut ledger, 1);
    granted(&ledger.settle(), &[]);
    ledger.end(first);
    granted(&ledger.settle(), &[large]);
    ledger.end(large);
    granted(&ledger.settle(), &[small]);
}

#[test]
fn a_file_larger_than_the_area_is_refused() {
    let mut ledger = area(4);
    let refusal = ledger
        .request_file(blocks(5))
        .expect_err("no wait could ever fit it");
    assert_eq!(
        *refusal.current_context(),
        RoomRefusal::LargerThanArea { asked: 5, area: 4 }
    );
    granted(&ledger.settle(), &[]);
}

#[test]
fn a_promise_is_lent_to_files_until_its_operation_writes() {
    let mut ledger = area(4);
    let promise = claim(&mut ledger, 4);
    granted(&ledger.settle(), &[promise]);
    let borrower = file(&mut ledger, 3);
    granted(&ledger.settle(), &[borrower]);

    let written = hold(&mut ledger, promise, 4);
    let later = file(&mut ledger, 1);
    granted(&ledger.settle(), &[]);
    ledger.end(borrower);
    granted(&ledger.settle(), &[written]);
    assert_eq!(ledger.left(promise), 0);

    ledger.end(written);
    granted(&ledger.settle(), &[later]);
    assert_eq!(ledger.left(promise), 4);
}

/// An operation that called its room in waits for whoever borrowed it, and then never again:
/// neither for its next file, nor after one of its files ended.
#[test]
fn room_a_claim_called_in_is_its_own_until_it_lends_it() {
    let mut ledger = area(4);
    let promise = claim(&mut ledger, 3);
    let borrower = file(&mut ledger, 2);
    granted(&ledger.settle(), &[borrower, promise]);
    let called = ledger.request_call_in(promise);
    granted(&ledger.settle(), &[]);
    ledger.end(borrower);
    granted(&ledger.settle(), &[called]);

    let large = file(&mut ledger, 2);
    granted(&ledger.settle(), &[]);
    let first = hold(&mut ledger, promise, 3);
    assert!(!ledger.waits(first));
    granted(&ledger.settle(), &[first]);
    ledger.end(first);
    granted(&ledger.settle(), &[]);
    let second = hold(&mut ledger, promise, 1);
    assert!(!ledger.waits(second));
    granted(&ledger.settle(), &[second]);

    ledger.lend(promise);
    granted(&ledger.settle(), &[large]);
    let third = hold(&mut ledger, promise, 2);
    granted(&ledger.settle(), &[]);
    ledger.end(large);
    granted(&ledger.settle(), &[third]);
}

#[test]
fn a_promise_raised_after_it_was_called_in_waits_for_its_borrowers() {
    let mut ledger = area(4);
    let promise = claim(&mut ledger, 1);
    granted(&ledger.settle(), &[promise]);
    let called = ledger.request_call_in(promise);
    let borrower = file(&mut ledger, 3);
    granted(&ledger.settle(), &[called, borrower]);

    assert!(ledger.raise_now(promise, 1));
    let written = hold(&mut ledger, promise, 2);
    granted(&ledger.settle(), &[]);
    ledger.end(borrower);
    granted(&ledger.settle(), &[written]);

    ledger.end(promise);
    ledger.end(written);
    let whole = file(&mut ledger, 4);
    granted(&ledger.settle(), &[whole]);
}

#[test]
fn a_file_that_needs_an_operation_to_end_lets_smaller_ones_pass() {
    let mut ledger = area(4);
    let promise = claim(&mut ledger, 2);
    let written = hold_granted(&mut ledger, promise, 2);
    let large = file(&mut ledger, 3);
    let small = file(&mut ledger, 1);
    granted(&ledger.settle(), &[small]);
    ledger.end(small);
    ledger.end(written);
    ledger.end(promise);
    granted(&ledger.settle(), &[large]);
}

fn hold_granted(ledger: &mut Ledger, promise: RequestId, count: u64) -> RequestId {
    granted(&ledger.settle(), &[promise]);
    let written = hold(ledger, promise, count);
    granted(&ledger.settle(), &[written]);
    written
}

#[test]
fn a_new_claim_leaves_room_for_a_file_that_waited_longer() {
    let mut ledger = area(4);
    let first = claim(&mut ledger, 2);
    let written = hold_granted(&mut ledger, first, 2);
    let large = file(&mut ledger, 3);
    let second = claim(&mut ledger, 2);
    granted(&ledger.settle(), &[]);
    ledger.end(written);
    ledger.end(first);
    granted(&ledger.settle(), &[large, second]);
}

#[test]
fn the_open_claim_is_completed_before_a_new_one_begins() {
    let mut ledger = area(10);
    let restore = open_claim(&mut ledger, 4);
    granted(&ledger.settle(), &[restore]);
    let backup = claim(&mut ledger, 6);
    granted(&ledger.settle(), &[backup]);
    let next = claim(&mut ledger, 1);
    let rest = ledger
        .request_rest(restore, 3)
        .assured("the whole claim fits the area");
    granted(&ledger.settle(), &[]);

    ledger.end(backup);
    granted(&ledger.settle(), &[rest, next]);
    assert_eq!(ledger.promised(restore), 7);
}

#[test]
fn a_file_that_waits_for_the_open_claim_does_not_keep_it_from_ending() {
    let mut ledger = area(10);
    let restore = open_claim(&mut ledger, 4);
    let archive = hold_granted(&mut ledger, restore, 4);
    let large = file(&mut ledger, 9);
    let rest = ledger
        .request_rest(restore, 2)
        .assured("the whole claim fits the area");
    granted(&ledger.settle(), &[rest]);
    ledger.end(archive);
    ledger.end(restore);
    granted(&ledger.settle(), &[large]);
}

#[test]
fn only_one_claim_is_open_at_a_time() {
    let mut ledger = area(10);
    let first = open_claim(&mut ledger, 2);
    let second = open_claim(&mut ledger, 2);
    granted(&ledger.settle(), &[first]);
    ledger.complete(first);
    granted(&ledger.settle(), &[second]);
    let third = open_claim(&mut ledger, 2);
    granted(&ledger.settle(), &[]);
    ledger.end(second);
    granted(&ledger.settle(), &[third]);
}

#[test]
fn a_claim_that_never_fits_beside_what_it_holds_is_refused() {
    let mut ledger = area(4);
    let restore = open_claim(&mut ledger, 3);
    granted(&ledger.settle(), &[restore]);
    let refusal = ledger
        .request_rest(restore, 2)
        .expect_err("the whole claim is larger than the area");
    assert_eq!(
        *refusal.current_context(),
        RoomRefusal::LargerThanArea { asked: 5, area: 4 }
    );
    let refusal = ledger
        .request_hold(restore, blocks(4))
        .expect_err("the claim has less left");
    assert_eq!(
        *refusal.current_context(),
        RoomRefusal::BeyondClaim { asked: 4, left: 3 }
    );
}

#[test]
fn kept_copies_are_given_up_oldest_first_and_only_when_that_makes_room() {
    let mut ledger = area(6);
    let busy = file(&mut ledger, 2);
    let older = file(&mut ledger, 1);
    let newer = file(&mut ledger, 1);
    granted(&ledger.settle(), &[busy, older, newer]);
    ledger.keep(newer);
    ledger.keep(older);

    // Both copies together would not make room for it: they stay until they are of use.
    let large = file(&mut ledger, 5);
    assert_eq!(ledger.settle(), Decided::default());
    ledger.end(busy);
    let decided = ledger.settle();
    granted(&decided, &[]);
    assert_eq!(decided.given_up, [newer], "one copy makes enough room");
    ledger.end(newer);
    granted(&ledger.settle(), &[large]);
    assert_eq!(ledger.files[&older].keeping, Keeping::Kept(4));
}

#[test]
fn an_ended_operation_promises_only_what_its_files_still_hold() {
    let mut ledger = area(4);
    let promise = claim(&mut ledger, 4);
    let archive = hold_granted(&mut ledger, promise, 2);
    ledger.end(promise);
    let next = claim(&mut ledger, 2);
    granted(&ledger.settle(), &[next]);
    ledger.end(archive);
    let last = claim(&mut ledger, 2);
    granted(&ledger.settle(), &[last]);
}

#[test]
fn a_promise_is_raised_at_once_only_when_nobody_waits_for_it() {
    let mut ledger = area(6);
    let capture = claim(&mut ledger, 1);
    granted(&ledger.settle(), &[capture]);
    assert!(ledger.raise_now(capture, 2));
    let waiting = claim(&mut ledger, 4);
    granted(&ledger.settle(), &[]);
    assert!(!ledger.raise_now(capture, 1), "another claim waits");
    ledger.lower_claim(capture, 1);
    granted(&ledger.settle(), &[waiting]);
    assert_eq!(ledger.promised(capture), 2);
}

/// One step of a generated history. Indices choose among what exists when the step runs.
#[derive(Debug, Clone, Copy, TypeGenerator)]
enum Step {
    File { blocks: u8 },
    Claim { blocks: u8, open: bool },
    Hold { claim: u8, blocks: u8 },
    Rest { blocks: u8 },
    Complete,
    Raise { claim: u8, blocks: u8 },
    Shrink { file: u8, blocks: u8 },
    Lower { claim: u8, blocks: u8 },
    CallIn { claim: u8 },
    Lend { claim: u8 },
    Keep { file: u8 },
    End { request: u8 },
    Settle,
}

/// What a test's operations know about their requests, kept apart from the ledger.
#[derive(Debug, Default)]
struct Expected {
    files: BTreeMap<RequestId, ExpectedFile>,
    claims: BTreeMap<RequestId, ExpectedClaim>,
    waiting: BTreeMap<RequestId, Asks>,
    open: Option<RequestId>,
}

#[derive(Debug, Clone, Copy)]
struct ExpectedFile {
    blocks: u64,
    claim: Option<RequestId>,
}

#[derive(Debug, Clone, Copy)]
struct ExpectedClaim {
    promised: u64,
    /// What nobody else may be given of it.
    free: u64,
    called_in: bool,
    ended: bool,
}

#[derive(Debug, Clone, Copy)]
enum Asks {
    File { blocks: u64 },
    Claim { blocks: u64, open: bool },
    Hold { claim: RequestId, blocks: u64 },
    CallIn { claim: RequestId },
    Rest { claim: RequestId, blocks: u64 },
}

impl Expected {
    fn held_by(&self, claim: RequestId) -> u64 {
        self.files
            .values()
            .filter(|file| file.claim == Some(claim))
            .map(|file| file.blocks)
            .sum()
    }

    fn asked_by(&self, claim: RequestId) -> u64 {
        let mut asked = 0_u64;
        for asks in self.waiting.values() {
            if let Asks::Hold { claim: of, blocks } = asks
                && *of == claim
            {
                asked = asked.checked_add(*blocks).assured("the area bounds it");
            }
        }
        asked
    }

    /// Records what the ledger granted and drops the copies it gave up, as the room around it does.
    fn settle(&mut self, ledger: &mut Ledger) {
        let mut decided = ledger.settle();
        loop {
            for id in &decided.granted {
                let asks = self
                    .waiting
                    .remove(id)
                    .assured("only a waiting request is given room");
                self.grant(*id, asks);
            }
            if decided.given_up.is_empty() {
                break;
            }
            for id in &decided.given_up {
                let copy = self.files.remove(id).assured("a kept copy exists");
                assert_eq!(copy.claim, None, "a claim's file is never given up");
                ledger.end(*id);
            }
            decided = ledger.settle();
        }
        assert_eq!(
            ledger.settle(),
            Decided::default(),
            "one change decides everything it can"
        );
        self.agrees_with(ledger);
    }

    fn grant(&mut self, id: RequestId, asks: Asks) {
        match asks {
            Asks::File { blocks } => {
                self.files.insert(
                    id,
                    ExpectedFile {
                        blocks,
                        claim: None,
                    },
                );
            }
            Asks::Hold { claim, blocks } => {
                self.files.insert(
                    id,
                    ExpectedFile {
                        blocks,
                        claim: Some(claim),
                    },
                );
                if let Some(holding) = self.claims.get_mut(&claim) {
                    let freed = holding.free.min(blocks);
                    holding.free = holding.free.checked_sub(freed).assured("it is capped");
                }
            }
            Asks::CallIn { claim } => {
                let unheld = self.unheld_by(claim);
                let called = self
                    .claims
                    .get_mut(&claim)
                    .assured("an operation outlives its wait");
                called.called_in = true;
                called.free = unheld;
            }
            Asks::Claim { blocks, open } => {
                self.claims.insert(
                    id,
                    ExpectedClaim {
                        promised: blocks,
                        free: 0,
                        called_in: false,
                        ended: false,
                    },
                );
                if open {
                    assert_eq!(self.open, None, "one claim is open at a time");
                    self.open = Some(id);
                }
            }
            Asks::Rest { claim, blocks } => {
                assert_eq!(self.open, Some(claim), "only the open claim is completed");
                self.open = None;
                let completed = self
                    .claims
                    .get_mut(&claim)
                    .assured("the open claim was granted");
                completed.promised = completed
                    .promised
                    .checked_add(blocks)
                    .assured("the area bounds it");
            }
        }
    }

    /// The area never gives or promises more than it has, and counts exactly what exists.
    fn agrees_with(&self, ledger: &Ledger) {
        let area = ledger.area();
        let held: u64 = self.files.values().map(|file| file.blocks).sum();
        let free: u64 = self.claims.values().map(|claim| claim.free).sum();
        let taken = held.checked_add(free).assured("the area bounds it");
        assert!(
            taken <= area,
            "files hold {held} and claims keep {free} free of {area}"
        );
        let mut promised = 0_u64;
        for (id, claim) in &self.claims {
            let used = self
                .held_by(*id)
                .checked_add(self.asked_by(*id))
                .assured("the area bounds it");
            assert!(used <= claim.promised, "a claim uses only its promise");
            assert!(claim.free <= self.unheld_by(*id));
            let owed = if claim.ended { used } else { claim.promised };
            promised = promised.checked_add(owed).assured("the area bounds it");
        }
        assert!(promised <= area, "claims are promised {promised} of {area}");
        for (id, file) in &self.files {
            assert_eq!(ledger.held(*id), file.blocks);
        }
        for (id, claim) in &self.claims {
            if !claim.ended {
                assert_eq!(ledger.promised(*id), claim.promised);
            }
        }
        for id in self.waiting.keys() {
            assert!(ledger.waits(*id));
        }
    }

    /// What the operation's files do not hold of its promise.
    fn unheld_by(&self, claim: RequestId) -> u64 {
        let promised = self
            .claims
            .get(&claim)
            .assured("the claim was granted")
            .promised;
        promised
            .checked_sub(self.held_by(claim))
            .assured("a claim's files hold no more than its promise")
    }

    /// Records that the file of `claim` gave `blocks` back.
    fn gave_back(&mut self, claim: Option<RequestId>, blocks: u64) {
        if let Some(claim) = claim
            && let Some(claim) = self.claims.get_mut(&claim)
            && claim.called_in
        {
            claim.free = claim.free.checked_add(blocks).assured("the area bounds it");
        }
    }

    fn end(&mut self, ledger: &mut Ledger, id: RequestId) {
        if let Some(claim) = self.claims.get_mut(&id) {
            claim.ended = true;
            claim.called_in = false;
            claim.free = 0;
            if self.open == Some(id) {
                self.open = None;
            }
        }
        if let Some(file) = self.files.remove(&id) {
            self.gave_back(file.claim, file.blocks);
        }
        self.waiting.remove(&id);
        ledger.end(id);
        self.forget_ended_claims();
    }

    fn forget_ended_claims(&mut self) {
        let empty: Vec<_> = self
            .claims
            .iter()
            .filter(|(id, claim)| {
                claim.ended && self.held_by(**id) == 0 && self.asked_by(**id) == 0
            })
            .map(|(id, _)| *id)
            .collect();
        for id in empty {
            self.claims.remove(&id);
        }
    }

    /// An operation cannot end while it waits for room it asked its claim for.
    fn waits_for_its_claim(&self, claim: RequestId) -> bool {
        self.waiting.values().any(|asks| match asks {
            Asks::Hold { claim: of, .. }
            | Asks::CallIn { claim: of }
            | Asks::Rest { claim: of, .. } => *of == claim,
            Asks::File { .. } | Asks::Claim { .. } => false,
        })
    }

    fn live_claims(&self) -> Vec<RequestId> {
        self.claims
            .iter()
            .filter(|(_, claim)| !claim.ended)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Ends whatever can end by itself: every file no operation holds, and every operation that
    /// waits for nothing, with its files. Returns whether anything could.
    fn end_what_ends_by_itself(&mut self, ledger: &mut Ledger) -> bool {
        let files = self
            .files
            .iter()
            .filter(|(_, file)| file.claim.is_none())
            .map(|(id, _)| *id);
        let mut ending: Vec<_> = files.collect();
        for claim in self.claims.keys() {
            if self.waits_for_its_claim(*claim) {
                continue;
            }
            for (id, file) in &self.files {
                if file.claim == Some(*claim) {
                    ending.push(*id);
                }
            }
            ending.push(*claim);
        }
        for id in &ending {
            self.end(ledger, *id);
        }
        !ending.is_empty()
    }

    fn run(&mut self, ledger: &mut Ledger, step: Step) {
        match step {
            Step::File { blocks } => self.ask_file(ledger, blocks),
            Step::Claim { blocks, open } => self.ask_claim(ledger, blocks, open),
            Step::Hold { claim, blocks } => self.ask_hold(ledger, claim, blocks),
            Step::Rest { blocks } => self.ask_rest(ledger, blocks),
            Step::Complete => {
                if let Some(open) = self.open
                    && !self.waits_for_its_claim(open)
                {
                    ledger.complete(open);
                    self.open = None;
                }
            }
            Step::Raise { claim, blocks } => {
                let Some(id) = choose(&self.live_claims(), claim) else {
                    return;
                };
                if ledger.raise_now(id, u64::from(blocks)) {
                    let raised = self.claims.get_mut(&id).assured("the claim was chosen");
                    raised.promised = raised
                        .promised
                        .checked_add(u64::from(blocks))
                        .assured("the area bounds it");
                }
            }
            Step::Lower { claim, blocks } => {
                let Some(id) = choose(&self.live_claims(), claim) else {
                    return;
                };
                ledger.lower_claim(id, u64::from(blocks));
                self.lowered(id, ledger.promised(id));
            }
            Step::CallIn { claim } => {
                let Some(id) = choose(&self.live_claims(), claim) else {
                    return;
                };
                let request = ledger.request_call_in(id);
                self.waiting.insert(request, Asks::CallIn { claim: id });
            }
            Step::Lend { claim } => {
                let Some(id) = choose(&self.live_claims(), claim) else {
                    return;
                };
                ledger.lend(id);
                let lending = self.claims.get_mut(&id).assured("the claim was chosen");
                lending.called_in = false;
                lending.free = 0;
            }
            Step::Shrink { file, blocks } => {
                let files: Vec<_> = self.files.keys().copied().collect();
                let Some(id) = choose(&files, file) else {
                    return;
                };
                let Some(blocks) = NonZeroU64::new(u64::from(blocks)) else {
                    return;
                };
                ledger.shrink_file(id, blocks);
                let shrunk = self.files.get_mut(&id).assured("the file was chosen");
                let kept = shrunk.blocks.min(blocks.get());
                let excess = shrunk.blocks.checked_sub(kept).assured("it is capped");
                shrunk.blocks = kept;
                let claim = shrunk.claim;
                self.gave_back(claim, excess);
                self.forget_ended_claims();
            }
            Step::Keep { file } => {
                let files: Vec<_> = self
                    .files
                    .iter()
                    .filter(|(_, file)| file.claim.is_none())
                    .map(|(id, _)| *id)
                    .collect();
                if let Some(id) = choose(&files, file) {
                    ledger.keep(id);
                }
            }
            Step::End { request } => {
                let mut requests: Vec<_> = self.files.keys().copied().collect();
                requests.extend(self.waiting.keys());
                for claim in self.live_claims() {
                    if !self.waits_for_its_claim(claim) {
                        requests.push(claim);
                    }
                }
                if let Some(id) = choose(&requests, request) {
                    self.end(ledger, id);
                }
            }
            Step::Settle => {}
        }
        self.settle(ledger);
    }

    fn lowered(&mut self, claim: RequestId, promised: u64) {
        self.claims
            .get_mut(&claim)
            .assured("the claim was chosen")
            .promised = promised;
        let unheld = self.unheld_by(claim);
        let lowered = self.claims.get_mut(&claim).assured("the claim was chosen");
        lowered.free = lowered.free.min(unheld);
    }

    fn ask_file(&mut self, ledger: &mut Ledger, count: u8) {
        let Some(count) = NonZeroU64::new(u64::from(count)) else {
            return;
        };
        match ledger.request_file(count) {
            Ok(id) => {
                self.waiting.insert(
                    id,
                    Asks::File {
                        blocks: count.get(),
                    },
                );
            }
            Err(_) => assert!(count.get() > ledger.area(), "only an impossible size"),
        }
    }

    fn ask_claim(&mut self, ledger: &mut Ledger, count: u8, open: bool) {
        let Some(count) = NonZeroU64::new(u64::from(count)) else {
            return;
        };
        let knowledge = if open {
            Knowledge::Partial
        } else {
            Knowledge::Whole
        };
        match ledger.request_claim(count, knowledge) {
            Ok(id) => {
                self.waiting.insert(
                    id,
                    Asks::Claim {
                        blocks: count.get(),
                        open,
                    },
                );
            }
            Err(_) => assert!(count.get() > ledger.area(), "only an impossible size"),
        }
    }

    fn ask_hold(&mut self, ledger: &mut Ledger, claim: u8, count: u8) {
        let Some(id) = choose(&self.live_claims(), claim) else {
            return;
        };
        let Some(count) = NonZeroU64::new(u64::from(count)) else {
            return;
        };
        let left = ledger.left(id);
        let free = self.claims.get(&id).assured("the claim was chosen").free;
        match ledger.request_hold(id, count) {
            Ok(request) => {
                assert!(
                    count.get() > free || !ledger.waits(request),
                    "room a claim keeps free is its own at once"
                );
                self.waiting.insert(
                    request,
                    Asks::Hold {
                        claim: id,
                        blocks: count.get(),
                    },
                );
            }
            Err(_) => assert!(count.get() > left, "only more than the claim has left"),
        }
    }

    fn ask_rest(&mut self, ledger: &mut Ledger, count: u8) {
        let Some(open) = self.open else {
            return;
        };
        if self.waits_for_its_claim(open) {
            return;
        }
        let blocks = u64::from(count);
        let whole = ledger
            .promised(open)
            .checked_add(blocks)
            .assured("the area bounds it");
        match ledger.request_rest(open, blocks) {
            Ok(request) => {
                self.waiting.insert(
                    request,
                    Asks::Rest {
                        claim: open,
                        blocks,
                    },
                );
            }
            Err(_) => assert!(whole > ledger.area(), "only an impossible size"),
        }
    }
}

fn choose(from: &[RequestId], index: u8) -> Option<RequestId> {
    let position = usize::from(index).checked_rem(from.len())?;
    from.get(position).copied()
}

/// Whatever was asked, held and promised, letting things end by themselves gives every request its
/// room in the end, and leaves the area empty.
#[test]
fn bolero_staging_room_never_stands_still_and_never_gives_more_than_it_has() {
    check!()
        .with_type::<(u8, Vec<Step>)>()
        .for_each(|(area, steps)| {
            let area = NonZeroU64::new(u64::from(*area) % 48).unwrap_or(NonZeroU64::MIN);
            let mut ledger = Ledger::new(area);
            let mut expected = Expected::default();
            for step in steps.iter().take(64) {
                expected.run(&mut ledger, *step);
            }
            while !expected.waiting.is_empty() {
                assert!(
                    expected.end_what_ends_by_itself(&mut ledger),
                    "requests wait and nothing that could make room for them will end: \
                     {expected:?}"
                );
                expected.settle(&mut ledger);
            }
            while expected.end_what_ends_by_itself(&mut ledger) {
                expected.settle(&mut ledger);
            }
            assert!(expected.files.is_empty() && expected.claims.is_empty());
            let whole = ledger
                .request_file(area)
                .assured("the whole area is one file's size at most");
            assert_eq!(ledger.settle().granted, [whole], "the area is empty again");
        });
}
