//! A proof that a request gets a token exactly while that token is sure to serve it.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claim about which token of a client may still be used.
//! - **Depends on.** The production rule.
//! - **Must not know.** Clocks, or how a token is renewed or refused.

use std::time::Duration;

use super::{TokenNumber, serves};

/// The time Google's own libraries leave before a token expires, counted apart from the rule.
const MARGIN_NANOS: u128 = 225_000_000_000;

#[kani::proof]
fn a_token_serves_exactly_while_it_outlasts_the_margin_and_is_not_refused() {
    let number: u64 = kani::any();
    let refused: Option<u64> = kani::any();
    let seconds: u64 = kani::any();
    let nanos: u32 = kani::any();
    // A duration carries a whole second over, so its fraction stays below one.
    kani::assume(nanos < 1_000_000_000);
    let expired: bool = kani::any();
    let left = if expired {
        None
    } else {
        Some(Duration::new(seconds, nanos))
    };

    let serves = serves(TokenNumber(number), refused.map(TokenNumber), left);

    let left_nanos = u128::from(seconds) * 1_000_000_000 + u128::from(nanos);
    let is_refused = match refused {
        Some(refused) => refused == number,
        None => false,
    };
    assert_eq!(serves, !is_refused && !expired && left_nanos > MARGIN_NANOS);
    kani::cover!(
        !expired && !is_refused && left_nanos == MARGIN_NANOS && !serves,
        "exactly the margin is left"
    );
    kani::cover!(
        !expired && !is_refused && left_nanos == MARGIN_NANOS + 1 && serves,
        "one nanosecond more than the margin is left"
    );
    kani::cover!(expired && !is_refused && !serves, "the token has expired");
    kani::cover!(
        !expired && is_refused && seconds == u64::MAX && !serves,
        "a refused token with the longest time left"
    );
    kani::cover!(
        refused.is_some() && !is_refused && serves,
        "another token of the client was refused"
    );
}
