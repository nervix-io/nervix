//! Layer: test harness.
//!
//! - **Owns.** How a unit's task finds the branches of a page while their state arrives, leaves or
//!   is asked for, played by a unit of a few keys.
//! - **Depends on.** The lookup and the decision about one key.
//! - **Must not know.** How a processor or a relay keeps, claims or releases a branch's state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_interconnect::state_change::{HolderVisit, VisitedKey};
use nervix_models::KeyVisit;

use super::*;
use crate::runtime::{holder_start, state_change::moves::RangeVisits, u32_branch_key};

const HOME: Unit = Unit::partition(5);
const HOLDER: Unit = Unit::partition(1);

/// A unit whose keys are the numbers of a map, and which has no state for any other key.
struct FewKeys {
    keys: BTreeMap<String, Key>,
    takes_part: bool,
    gives_claims_up: bool,
    /// The keys the lookup asked for, in order.
    demanded: Vec<String>,
}

#[derive(Clone, Copy)]
enum Key {
    Moving,
    Held(&'static str),
    /// Held as the unit's own, whatever other units have for the key.
    Own(&'static str),
    GivenAway,
}

impl FewKeys {
    fn having(keys: &[(u32, Key)]) -> Self {
        let mut few = Self {
            keys: BTreeMap::new(),
            takes_part: true,
            gives_claims_up: false,
            demanded: Vec::new(),
        };
        for (number, key) in keys {
            few.set(*number, *key);
        }
        few
    }

    fn set(&mut self, number: u32, key: Key) {
        self.keys.insert(text(&key_of(number)), key);
    }
}

impl StateKeeper for FewKeys {
    type State = &'static str;

    fn unit(&self) -> Unit {
        HOME
    }

    fn hold(&self, key: &Option<BranchKey>) -> KeyHold<Self::State> {
        match self.keys.get(&text(key)) {
            Some(Key::Moving) => KeyHold::Moving,
            Some(Key::Held(state)) => KeyHold::Held {
                state: *state,
                origin: StateOrigin::Unknown,
                copy: HolderCopy::Unread,
            },
            Some(Key::Own(state)) => KeyHold::Held {
                state: *state,
                origin: StateOrigin::Own,
                copy: HolderCopy::Unread,
            },
            Some(Key::GivenAway) => KeyHold::GivenAway,
            None => KeyHold::NotHeld,
        }
    }

    fn takes_part(&self) -> bool {
        self.takes_part
    }

    fn demand(&mut self, key: &BranchKey) {
        self.demanded.push(key.as_str().to_string());
        self.keys.insert(key.as_str().to_string(), Key::Moving);
    }

    fn gives_claims_up(&self) -> bool {
        self.gives_claims_up
    }
}

fn key_of(number: u32) -> Option<BranchKey> {
    u32_branch_key("tenant", number)
}

fn text(key: &Option<BranchKey>) -> String {
    match key {
        Some(key) => key.as_str().to_string(),
        None => String::new(),
    }
}

/// The keys of these numbers left `HOLDER` before a statement visited them there.
fn left(numbers: &[u32]) -> VisitedKeys {
    visited(numbers, KeyVisit::Left)
}

/// A statement visited the keys of these numbers in `HOLDER`, each as `visit` says.
fn visited(numbers: &[u32], visit: KeyVisit) -> VisitedKeys {
    let mut keys = Vec::new();
    for key in numbers.iter().filter_map(|number| key_of(*number)) {
        keys.push(VisitedKey {
            fingerprint: key.fingerprint(),
            visit,
        });
    }
    VisitedKeys::Placed(Arc::new(RangeVisits::of(&[HolderVisit {
        holder: HOLDER,
        start: holder_start(1),
        keys,
    }])))
}

fn unvisited() -> VisitedKeys {
    VisitedKeys::Placed(Arc::new(RangeVisits::default()))
}

type Places = Vec<StatePlace<&'static str>>;

fn lookup(
    visited: VisitedKeys,
    numbers: &[u32],
) -> (PageLookup<&'static str>, oneshot::Receiver<Places>) {
    let (response, places) = oneshot::channel();
    let keys = numbers.iter().map(|number| key_of(*number));
    (PageLookup::new(visited, keys, response), places)
}

/// The answer, in words.
fn answered(mut places: oneshot::Receiver<Places>) -> Vec<&'static str> {
    let mut words = Vec::new();
    for place in places.try_recv().assured("the lookup answered") {
        words.push(match place {
            StatePlace::Here { state, .. } => state,
            StatePlace::Absent => "absent",
            StatePlace::Elsewhere => "elsewhere",
        });
    }
    words
}

#[test]
fn a_page_is_answered_at_once_in_the_order_it_was_asked_for() {
    let mut unit = FewKeys::having(&[(1, Key::Held("one")), (3, Key::GivenAway)]);
    let (lookup, places) = lookup(unvisited(), &[3, 2, 1]);
    assert!(lookup.advance(&mut unit).is_none());
    assert_eq!(answered(places), ["elsewhere", "absent", "one"]);
}

#[test]
fn a_page_waits_for_each_branch_that_did_not_settle_and_goes_on_from_there() {
    let mut unit = FewKeys::having(&[
        (1, Key::Held("one")),
        (2, Key::Moving),
        (3, Key::Held("three")),
        (4, Key::Moving),
    ]);
    let (lookup, mut places) = lookup(unvisited(), &[1, 2, 3, 4]);
    let lookup = lookup.advance(&mut unit);
    assert!(places.try_recv().is_err(), "a page is answered whole");

    // What was found before stays found, whatever becomes of it in the unit.
    unit.set(1, Key::GivenAway);
    unit.set(2, Key::Held("two"));
    let lookup = lookup.and_then(|lookup| lookup.advance(&mut unit));
    assert!(places.try_recv().is_err());

    unit.set(4, Key::Held("four"));
    let lookup = lookup.and_then(|lookup| lookup.advance(&mut unit));
    assert!(lookup.is_none());
    assert_eq!(answered(places), ["one", "two", "three", "four"]);
}

#[test]
fn a_key_that_left_its_holder_and_did_not_arrive_is_asked_for_once() {
    let mut unit = FewKeys::having(&[]);
    let (lookup, places) = lookup(left(&[7, 8]), &[7, 8, 9]);
    let lookup = lookup.advance(&mut unit);
    assert_eq!(unit.demanded, [text(&key_of(7))]);

    // One arrives, no unit has the other any more, and nobody spoke of the last one.
    unit.set(7, Key::Held("seven"));
    let lookup = lookup.and_then(|lookup| lookup.advance(&mut unit));
    assert_eq!(unit.demanded, [text(&key_of(7)), text(&key_of(8))]);
    unit.keys.remove(&text(&key_of(8)));
    let lookup = lookup.and_then(|lookup| lookup.advance(&mut unit));
    assert!(lookup.is_none());
    assert_eq!(unit.demanded.len(), 2);
    assert_eq!(answered(places), ["seven", "absent", "absent"]);
}

/// A unit gives the claim of a key up when the key's state lies on a node that is gone for now. Such
/// a key is not one without state, and the statement has to look for it again after the restart.
#[test]
fn a_key_whose_claim_was_given_up_is_not_taken_for_one_without_state() {
    let mut unit = FewKeys::having(&[]);
    let (page, mut places) = lookup(left(&[7]), &[9, 7]);
    let page = page.advance(&mut unit);
    assert_eq!(unit.demanded, [text(&key_of(7))]);

    unit.gives_claims_up = true;
    unit.keys.remove(&text(&key_of(7)));
    let page = page.and_then(|page| page.advance(&mut unit));
    assert!(page.is_some(), "the page waits for its unit to end");
    assert!(places.try_recv().is_err());
    assert_eq!(unit.demanded.len(), 1, "a key is asked for once");

    // A key that no holder gave away has no state anywhere, whatever becomes of claims.
    let (other, places) = lookup(left(&[7]), &[9]);
    assert!(other.advance(&mut unit).is_none());
    assert_eq!(answered(places), ["absent"]);
}

/// A transition that ended has every key in its own unit, so there is no unit to ask.
/// A key that inherits its partition can have rows of its own in two units, so what a visit of the
/// one did says nothing of the other.
#[test]
fn a_page_finds_what_is_the_units_own_whatever_another_unit_settled() {
    let mut unit = FewKeys::having(&[(1, Key::Held("brought along")), (2, Key::Own("own"))]);
    let settled = visited(&[1, 2], KeyVisit::Settled);
    let (page, places) = lookup(settled, &[1, 2]);

    assert!(page.advance(&mut unit).is_none());
    let mut places = places;
    let found = places.try_recv().assured("the lookup answered");
    assert!(matches!(
        found.as_slice(),
        [
            StatePlace::Elsewhere,
            StatePlace::Here {
                state: "own",
                own: true
            }
        ]
    ));
    assert!(unit.demanded.is_empty());
}

#[test]
fn a_unit_outside_a_transition_asks_for_nothing() {
    let mut unit = FewKeys::having(&[]);
    unit.takes_part = false;
    let (lookup, places) = lookup(left(&[7]), &[7]);
    assert!(lookup.advance(&mut unit).is_none());
    assert!(unit.demanded.is_empty());
    assert_eq!(answered(places), ["absent"]);
}

#[test]
fn a_unit_that_holds_keys_for_others_answers_only_for_those_it_still_has() {
    let mut unit = FewKeys::having(&[(1, Key::Held("one")), (2, Key::GivenAway), (4, Key::Moving)]);
    let (lookup, places) = lookup(VisitedKeys::Misplaced, &[1, 2, 3, 4]);
    let lookup = lookup.advance(&mut unit);
    assert!(lookup.is_some(), "a release that is under way ends first");
    unit.set(4, Key::Held("four"));
    assert!(
        lookup
            .and_then(|lookup| lookup.advance(&mut unit))
            .is_none()
    );
    assert!(unit.demanded.is_empty());
    assert_eq!(answered(places), ["one", "elsewhere", "elsewhere", "four"]);
}

#[test]
fn a_lookup_nobody_waits_for_ends() {
    let mut unit = FewKeys::having(&[(1, Key::Moving)]);
    let (lookup, places) = lookup(unvisited(), &[1]);
    drop(places);
    assert!(lookup.advance(&mut unit).is_none());
}
