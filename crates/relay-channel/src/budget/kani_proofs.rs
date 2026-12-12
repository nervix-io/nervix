//! Sequential claims over the production admission decision and the packed budget word.

use std::num::NonZeroU64;

use meticulous::OptionExt as _;

use super::{Admission, State, Transition};

// The budget word's documented layout, written here independently of the production constants so
// that a changed mask, shift or tag fails these claims: the charged bytes in the lowest 27 bits,
// the limit in the next 27, the waiter count in the nine bits above them and the inline tag in the
// top bit.
const FIELD_MAX: u64 = (1 << 27) - 1;
const LIMIT_SHIFT: u32 = 27;
const WAITING_SHIFT: u32 = 54;
const WAITING_MAX: u64 = (1 << 9) - 1;
const TAG_SHIFT: u32 = 63;

#[kani::proof]
fn a_live_relay_grants_every_exact_fit() {
    let limit: u64 = kani::any();
    let used: u64 = kani::any();
    kani::assume(limit > 0 && used < limit);

    let room = limit - used;
    let state = State {
        used,
        waiting: 0,
        closed: false,
        readers: true,
        ..State::new(NonZeroU64::new(limit).assured("the proof assumes a positive limit"))
    };
    let weight = NonZeroU64::new(room).assured("used is below the limit");
    kani::cover!(used == 0 && limit == 1, "empty one-byte relay");
    kani::cover!(used == limit - 1, "one byte remains");
    kani::cover!(limit == u64::MAX && used == 0, "full-width reservation");

    match state.charge(weight) {
        Transition::Changed(next, Admission::Granted) => {
            assert_eq!(next.used, limit);
            assert_eq!(next.limit, state.limit);
            assert_eq!(next.waiting, state.waiting);
            assert_eq!(next.closed, state.closed);
            assert_eq!(next.readers, state.readers);
        }
        _ => panic!("an exact fit on a live relay must be granted"),
    }
}

/// Every state the budget can hold, the ending flags and counts no inline word can carry
/// included.
fn any_state() -> State {
    State {
        limit: kani::any(),
        used: kani::any(),
        waiting: kani::any(),
        closed: kani::any(),
        readers: kani::any(),
    }
}

/// The admission precedence the relay channel documents, computed over widened arithmetic that
/// cannot overflow: an ending refuses first (a closed relay, then one without readers), then a
/// request larger than the whole limit; a request whose weight the limit cannot take beside the
/// charge waits, which includes every request after a shrink left the charge above the limit;
/// anything else is granted.
fn expected_admission(state: State, weight: NonZeroU64) -> Admission {
    let limit = u128::from(state.limit.get());
    let requested = u128::from(weight.get());
    let charged = u128::from(state.used) + requested;
    if state.closed {
        return Admission::Closed;
    }
    if !state.readers {
        return Admission::NoReaders;
    }
    if requested > limit {
        return Admission::Oversized { limit: state.limit };
    }
    if charged > limit {
        return Admission::Waiting;
    }
    Admission::Granted
}

/// Reachable boundaries of each outcome: the largest grants and the requests one byte beyond them.
fn cover_admission_limits(state: State, weight: NonZeroU64, expected: Admission) {
    let limit = u128::from(state.limit.get());
    let used = u128::from(state.used);
    let requested = u128::from(weight.get());
    let granted = expected == Admission::Granted;
    let waiting = expected == Admission::Waiting;
    kani::cover!(
        granted && state.limit == NonZeroU64::MAX && used + requested == limit,
        "a full-width exact fit"
    );
    kani::cover!(
        granted && weight == state.limit,
        "the largest request that is not oversized"
    );
    kani::cover!(
        waiting && used <= limit && used + requested == limit + 1,
        "one byte more than the remaining room"
    );
    kani::cover!(
        waiting && used > limit,
        "a request waiting while a shrink leaves the charge above the limit"
    );
    kani::cover!(
        matches!(expected, Admission::Oversized { .. }) && requested == limit + 1,
        "the smallest oversized request"
    );
}

/// Reachable states where several refusals apply at once, so the first in the precedence wins.
fn cover_admission_precedence(state: State, weight: NonZeroU64, expected: Admission) {
    let oversized = weight > state.limit;
    let shrunk = state.used > state.limit.get();
    kani::cover!(
        expected == Admission::Closed && !state.readers && oversized && shrunk,
        "a closed relay refuses before every other refusal"
    );
    kani::cover!(
        expected == Admission::NoReaders && oversized && shrunk,
        "a relay without readers refuses before an oversized request"
    );
    kani::cover!(
        matches!(expected, Admission::Oversized { .. }) && shrunk,
        "an oversized request refuses before a shrink makes it wait"
    );
}

#[kani::proof]
fn every_charge_follows_the_admission_precedence() {
    let state = any_state();
    let weight: NonZeroU64 = kani::any();
    let expected = expected_admission(state, weight);
    cover_admission_limits(state, weight, expected);
    cover_admission_precedence(state, weight, expected);

    match state.charge(weight) {
        Transition::Observed(outcome) => {
            assert_eq!(outcome, expected);
            assert_ne!(
                outcome,
                Admission::Granted,
                "a grant always changes the charge"
            );
        }
        Transition::Changed(next, outcome) => {
            assert_eq!(outcome, Admission::Granted);
            assert_eq!(expected, Admission::Granted);
            // A grant adds exactly its weight to the charge and leaves every other field.
            assert_eq!(
                u128::from(next.used),
                u128::from(state.used) + u128::from(weight.get())
            );
            assert_eq!(
                State {
                    used: state.used,
                    ..next
                },
                state
            );
        }
    }
}

/// Whether the documented layout can carry the state: a live relay whose limit, charge and waiter
/// count each fit their field.
fn fits_the_word(state: State) -> bool {
    let waiters_fit = matches!(u64::try_from(state.waiting), Ok(waiting) if waiting <= WAITING_MAX);
    let sizes_fit = state.limit.get() <= FIELD_MAX && state.used <= FIELD_MAX;
    !state.closed && state.readers && sizes_fit && waiters_fit
}

/// Reachable endpoints of the selection between the word and a publication slot.
fn cover_inline_selection(state: State, inline: bool) {
    let live = !state.closed && state.readers;
    let waiting = u64::try_from(state.waiting).ok();
    let limit = state.limit.get();
    let waiters_fit = matches!(waiting, Some(count) if count <= WAITING_MAX);
    kani::cover!(
        inline && limit == FIELD_MAX && state.used == FIELD_MAX && waiting == Some(WAITING_MAX),
        "the largest inline state fills every field"
    );
    kani::cover!(
        inline && limit == 1 && state.used == 0 && state.waiting == 0,
        "the smallest inline state"
    );
    kani::cover!(
        live && limit <= FIELD_MAX && waiters_fit && state.used == FIELD_MAX + 1,
        "the first charge beyond the word"
    );
    kani::cover!(
        live && state.used <= FIELD_MAX && waiters_fit && limit == FIELD_MAX + 1,
        "the first limit beyond the word"
    );
    kani::cover!(
        live && limit <= FIELD_MAX && state.used <= FIELD_MAX && waiting == Some(WAITING_MAX + 1),
        "the first waiter count beyond the word"
    );
    kani::cover!(
        inline && state.used > limit,
        "a charge above a shrunken limit stays inline"
    );
}

/// Reachable endpoints where only an ending keeps a state out of the word.
fn cover_ending_selection(state: State) {
    let sizes_fit = state.limit.get() <= FIELD_MAX && state.used <= FIELD_MAX;
    let waiters_fit = matches!(u64::try_from(state.waiting), Ok(waiting) if waiting <= WAITING_MAX);
    kani::cover!(
        state.closed && state.readers && sizes_fit && waiters_fit,
        "a closed relay leaves the word"
    );
    kani::cover!(
        !state.closed && !state.readers && sizes_fit && waiters_fit,
        "a relay without readers leaves the word"
    );
}

#[kani::proof]
fn the_budget_word_holds_exactly_the_inline_states() {
    let state = any_state();
    let inline = fits_the_word(state);
    cover_inline_selection(state, inline);
    cover_ending_selection(state);

    let Some(word) = state.direct() else {
        assert!(!inline, "every state the layout can carry takes the word");
        return;
    };
    assert!(inline, "only a state the layout can carry takes the word");
    assert_eq!(word >> TAG_SHIFT, 1, "an inline word carries the tag");
    assert_eq!(word & FIELD_MAX, state.used);
    assert_eq!((word >> LIMIT_SHIFT) & FIELD_MAX, state.limit.get());
    assert_eq!(
        Some((word >> WAITING_SHIFT) & WAITING_MAX),
        u64::try_from(state.waiting).ok()
    );
    assert_eq!(State::from_direct(word), state);
}

fn any_inline_word() -> u64 {
    let word: u64 = kani::any();
    let limit = (word >> LIMIT_SHIFT) & FIELD_MAX;
    // `direct` writes the tag and a positive limit; every other field takes every value.
    kani::assume(word >> TAG_SHIFT == 1 && limit != 0);
    word
}

#[kani::proof]
fn every_inline_word_decodes_to_the_state_it_encodes() {
    let word = any_inline_word();
    let used = word & FIELD_MAX;
    let limit = (word >> LIMIT_SHIFT) & FIELD_MAX;
    let waiting = (word >> WAITING_SHIFT) & WAITING_MAX;
    kani::cover!(word == u64::MAX, "the word with every field at its maximum");
    kani::cover!(
        used == 0 && limit == 1 && waiting == 0,
        "the smallest inline word"
    );
    kani::cover!(used > limit, "a charge above a shrunken limit");

    let state = State::from_direct(word);
    assert!(!state.closed, "an inline word is never closed");
    assert!(state.readers, "an inline word always has readers");
    assert_eq!(state.used, used);
    assert_eq!(state.limit.get(), limit);
    assert_eq!(u64::try_from(state.waiting).ok(), Some(waiting));
    assert_eq!(state.direct(), Some(word));
}

fn encoded_inline_state(expected: State) -> u64 {
    expected
        .direct()
        .assured("these transitions keep the state inline")
}

#[kani::proof]
fn an_inline_reservation_follows_the_budget_rule() {
    let word = any_inline_word();
    let state = State::from_direct(word);
    let weight: NonZeroU64 = kani::any();
    let admission = expected_admission(state, weight);
    let waiting_for_turn = admission == Admission::Granted && state.waiting != 0;
    let expected = if waiting_for_turn {
        Admission::Waiting
    } else {
        admission
    };

    let limit = u128::from(state.limit.get());
    let used = u128::from(state.used);
    let requested = u128::from(weight.get());
    kani::cover!(
        expected == Admission::Granted
            && limit == u128::from(FIELD_MAX)
            && used + requested == limit,
        "an exact fit at the largest inline limit"
    );
    kani::cover!(
        expected == Admission::Waiting
            && state.waiting == 0
            && requested <= limit
            && used <= limit
            && used + requested == limit + 1,
        "one byte beyond the remaining room"
    );
    kani::cover!(
        waiting_for_turn,
        "room exists but a queued request has priority"
    );
    kani::cover!(
        admission == Admission::Waiting && state.waiting == 0 && used > limit,
        "a shrink leaves more bytes charged than the inline limit"
    );
    kani::cover!(
        matches!(expected, Admission::Oversized { .. })
            && state.waiting != 0
            && requested == limit + 1,
        "an oversized request is refused even with queued requests"
    );

    let actual = State::direct_reserve(word, weight);
    if expected == Admission::Granted {
        let next = State {
            used: state.used + weight.get(),
            ..state
        };
        assert_eq!(actual, Ok(encoded_inline_state(next)));
    } else {
        assert_eq!(actual, Err(expected));
    }
}

#[kani::proof]
fn an_inline_head_grant_returns_a_held_charge_and_removes_one_waiter() {
    let word = any_inline_word();
    let state = State::from_direct(word);
    let weight: NonZeroU64 = kani::any();
    let returned_weight: u64 = kani::any();
    kani::assume(state.waiting != 0 && returned_weight <= state.used);

    let after_return = State {
        used: state.used - returned_weight,
        ..state
    };
    let admission = expected_admission(after_return, weight);
    let granted = admission == Admission::Granted;
    let takes_whole_limit = weight == state.limit;
    kani::cover!(
        granted && takes_whole_limit && returned_weight > 0 && state.limit.get() == FIELD_MAX,
        "returning a charge lets the head take the entire largest inline limit"
    );
    kani::cover!(
        granted && !takes_whole_limit && returned_weight == 0,
        "the head fits alongside a charge with no return"
    );
    kani::cover!(
        admission == Admission::Waiting && returned_weight > 0,
        "the head still waits after a return"
    );
    kani::cover!(
        matches!(admission, Admission::Oversized { .. }) && returned_weight > 0,
        "the head is oversized even with a return"
    );
    kani::cover!(
        admission == Admission::Waiting && returned_weight == 0 && state.used > state.limit.get(),
        "the head waits after a shrink with no return"
    );

    let actual = State::direct_reserve_head(word, weight, returned_weight);
    if granted {
        let next = State {
            used: after_return.used + weight.get(),
            waiting: state.waiting - 1,
            ..state
        };
        assert_eq!(
            actual,
            Some((encoded_inline_state(next), takes_whole_limit))
        );
    } else {
        assert_eq!(
            actual, None,
            "an ungranted head goes to the state-based path"
        );
    }
}

#[kani::proof]
fn an_inline_return_defers_only_when_requested_and_waiters_exist() {
    let word = any_inline_word();
    let state = State::from_direct(word);
    let weight: NonZeroU64 = kani::any();
    kani::assume(weight.get() <= state.used);
    let defer: bool = kani::any();
    let waiting = state.waiting != 0;
    kani::cover!(
        defer && !waiting && weight.get() == state.used,
        "a return that can defer clears the whole charge with no waiters"
    );
    kani::cover!(
        defer && waiting,
        "a return leaves the charge for a queued request"
    );
    kani::cover!(
        !defer && waiting && state.used > state.limit.get(),
        "an immediate return sees waiters even above a shrunken limit"
    );
    kani::cover!(!defer && !waiting, "an immediate return with no waiters");

    let actual = if defer {
        State::direct_return_charge::<true>(word, weight)
    } else {
        State::direct_return_charge::<false>(word, weight)
    };
    if defer && waiting {
        assert_eq!(actual, None);
    } else {
        let next = State {
            used: state.used - weight.get(),
            ..state
        };
        assert_eq!(actual, Some((encoded_inline_state(next), waiting)));
    }
}
