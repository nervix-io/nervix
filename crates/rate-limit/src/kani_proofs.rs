//! Bounded Kani proofs of the production rate-limit read-split decision.
//!
//! Layer: test harness.
//!
//! - **Owns.** Proof of [`crate::split_read_into`] (the decision core called by
//!   [`crate::split_read`]) over every sequence of up to six message verdicts (accepted, refused
//!   by `PAUSE`, refused by `SKIP`, never admissible).
//! - **Depends on.** The production [`crate::split_read_into`] function and its verdict types.
//! - **Must not know.** Connectors, clocks, async runtimes or graph routing.

use std::convert::Infallible;

use crate::{ReadMessageVerdict, ReturnedSuffix, SkippedMessage, split_read_into};

/// Maximum batch length explored symbolically. Six elements cover empty batches, single-element
/// batches, pause at the start/middle/end, and every combination of accepted, skipped and
/// never-admissible verdicts before and after the first `PAUSE` refusal.
const MAX_BATCH_LEN: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq, kani::Arbitrary)]
enum SymbolicVerdict {
    Accepted,
    Paused,
    Skipped,
    NeverAdmissible,
}

impl SymbolicVerdict {
    fn into_verdict(self, marker: u8) -> ReadMessageVerdict<u8, u8> {
        match self {
            Self::Accepted => ReadMessageVerdict::Accepted,
            Self::Paused => ReadMessageVerdict::Paused(marker),
            Self::Skipped => ReadMessageVerdict::Skipped(marker),
            Self::NeverAdmissible => ReadMessageVerdict::NeverAdmissible(marker),
        }
    }
}

#[kani::proof]
#[kani::unwind(8)]
fn split_read_partitions_every_verdict_sequence_in_order() {
    let len = usize::from(kani::any_where(|len: &u8| {
        usize::from(*len) <= MAX_BATCH_LEN
    }));
    let verdicts: [SymbolicVerdict; MAX_BATCH_LEN] = kani::any();

    let mut judged = [false; MAX_BATCH_LEN];
    let mut accepted = [0usize; MAX_BATCH_LEN];
    let mut accepted_len = 0usize;
    let mut skipped_index = [0usize; MAX_BATCH_LEN];
    let mut skipped_refusal = [0u8; MAX_BATCH_LEN];
    let mut skipped_len = 0usize;
    let mut next_marker = 0u8;

    let returned = match split_read_into::<u8, u8, Infallible>(
        len,
        |index| {
            kani::assert(index < len, "split_read only judges indices within 0..len");
            kani::assert(!judged[index], "split_read judges each index at most once");
            judged[index] = true;
            let marker = next_marker;
            kani::assert(
                usize::from(marker) == index,
                "split_read judges indices in ascending order from zero",
            );
            next_marker += 1;
            Ok(verdicts[index].into_verdict(marker))
        },
        |index| {
            kani::assert(accepted_len < MAX_BATCH_LEN, "accepted fits within batch");
            accepted[accepted_len] = index;
            accepted_len += 1;
        },
        |SkippedMessage { index, refusal }| {
            kani::assert(skipped_len < MAX_BATCH_LEN, "skipped fits within batch");
            skipped_index[skipped_len] = index;
            skipped_refusal[skipped_len] = refusal;
            skipped_len += 1;
        },
    ) {
        Ok(returned) => returned,
        Err(never) => match never {},
    };

    let mut first_pause: Option<(usize, u8)> = None;
    let mut scan = 0usize;
    let mut scan_marker = 0u8;
    while scan < len {
        if verdicts[scan] == SymbolicVerdict::Paused {
            first_pause = Some((scan, scan_marker));
            break;
        }
        scan += 1;
        scan_marker += 1;
    }

    let prefix_len = accepted_len + skipped_len;
    match first_pause {
        Some((pause_index, pause_marker)) => {
            kani::assert(
                returned
                    == Some(ReturnedSuffix {
                        start: pause_index,
                        count: len - pause_index,
                        pause: pause_marker,
                    }),
                "returned suffix starts at the first PAUSE refusal and holds every remaining item",
            );
            kani::assert(
                prefix_len == pause_index,
                "prefix length matches first PAUSE index",
            );
        }
        None => {
            kani::assert(returned.is_none(), "no PAUSE refusal returns nothing");
            kani::assert(
                prefix_len == len,
                "prefix covers every item when no PAUSE refused",
            );
        }
    }

    // Independent single-pass verification: every position in 0..len lands in exact original order
    // into accepted, skipped, or returned, and judging stops at the first PAUSE refusal.
    let mut a = 0usize;
    let mut s = 0usize;
    let mut pos = 0usize;
    while pos < len {
        match first_pause {
            Some((pause_index, _)) if pos >= pause_index => {
                kani::assert(
                    judged[pos] == (pos == pause_index),
                    "judging stops at the first PAUSE refusal and never touches later items",
                );
            }
            _ => {
                kani::assert(judged[pos], "every prefix item is judged");
                match verdicts[pos] {
                    SymbolicVerdict::Accepted => {
                        kani::assert(
                            a < accepted_len,
                            "accepted contains every accepted prefix item",
                        );
                        kani::assert(
                            accepted[a] == pos,
                            "accepted preserves exact ascending read order",
                        );
                        a += 1;
                    }
                    SymbolicVerdict::Skipped | SymbolicVerdict::NeverAdmissible => {
                        kani::assert(
                            s < skipped_len,
                            "skipped contains every refused prefix item",
                        );
                        kani::assert(
                            skipped_index[s] == pos,
                            "skipped preserves exact ascending read order",
                        );
                        kani::assert(
                            usize::from(skipped_refusal[s]) == pos,
                            "each refusal stays paired with its message",
                        );
                        s += 1;
                    }
                    SymbolicVerdict::Paused => {
                        kani::assert(false, "no PAUSE verdict appears before first_pause");
                    }
                }
            }
        }
        pos += 1;
    }
    kani::assert(a == accepted_len, "accepted contains no extra items");
    kani::assert(s == skipped_len, "skipped contains no extra items");

    // Reachable boundary witnesses.
    kani::cover!(len == 0 && returned.is_none(), "empty read batch");
    kani::cover!(
        len > 0 && accepted_len == len && returned.is_none(),
        "every message accepted"
    );
    kani::cover!(
        len >= 2
            && returned.is_some_and(|r| r.start == 0 && r.count == len)
            && accepted_len == 0
            && skipped_len == 0,
        "first message refused by PAUSE returns whole batch"
    );
    kani::cover!(
        len >= 4
            && accepted_len > 0
            && skipped_len > 0
            && returned.is_some_and(|r| r.start > 0 && r.count >= 2),
        "mixed accepted and skipped prefix before a multi-message returned suffix"
    );
    kani::cover!(
        len >= 2 && returned.is_none() && accepted_len == 0 && skipped_len == len,
        "every message skipped or never admissible with no pause"
    );
    kani::cover!(
        len >= 2 && returned.is_some_and(|r| r.start == len - 1 && r.count == 1),
        "pause on the last message returns only that message"
    );
}
