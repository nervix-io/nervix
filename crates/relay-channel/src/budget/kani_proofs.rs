//! Sequential claims over the production admission decision.

use std::num::NonZeroU64;

use meticulous::OptionExt as _;

use super::{Admission, State, Transition};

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
