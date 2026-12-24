//! Full-width proofs of which rows of a batch travel next.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claims of the slice cursor for every batch length, every part of it and every
//!   size in bytes: which part is cut and what is left of it, which rows follow an admitted part,
//!   and which bounds a refusal leaves. A new batch with rows is a position with rows left, and
//!   every step from such a position leaves another one or the end of the batch, so the claims hold
//!   after any number of steps: the admitted parts cover every row once and in order.
//! - **Depends on.** The production cursor and the bounds a receiver names.
//! - **Must not know.** What a row holds, how a part is encoded or how it travels.

use std::num::NonZeroU64;

use nervix_models::PeerReceiveBounds;

use super::{RelayPartFit, RelaySliceCursor};

/// Any position in any batch that has rows left: the rows admitted so far, the length of the part
/// that follows them, and the bounds the receiver named, if it named any.
struct SliceCase {
    rows: usize,
    admitted: usize,
    length: usize,
    bounds: Option<PeerReceiveBounds>,
}

impl SliceCase {
    fn symbolic() -> Self {
        let rows: usize = kani::any();
        let admitted = kani::any_where(|admitted: &usize| *admitted < rows);
        let length = kani::any_where(|length: &usize| *length >= 1 && *length <= rows - admitted);
        let named: bool = kani::any();
        Self {
            rows,
            admitted,
            length,
            bounds: named.then(any_bounds),
        }
    }

    fn cursor(&self) -> RelaySliceCursor {
        RelaySliceCursor {
            rows: self.rows,
            admitted: self.admitted,
            length: self.length,
            bounds: self.bounds,
        }
    }

    /// The rows behind the selected part, counted widened.
    fn behind(&self) -> u128 {
        wide(self.rows) - wide(self.admitted) - wide(self.length)
    }

    /// The part `cursor` selects starts at the same row of the same batch.
    fn starts_where_it_did(&self, cursor: &RelaySliceCursor) -> bool {
        cursor.total_rows() == self.rows && cursor.admitted_rows() == self.admitted
    }
}

fn any_bounds() -> PeerReceiveBounds {
    PeerReceiveBounds {
        relay_batch_bytes: kani::any(),
        relay_decoded_bytes: kani::any(),
        bulk_chunk_bytes: kani::any(),
        bulk_window_bytes: kani::any(),
    }
}

fn wide(rows: usize) -> u128 {
    u128::try_from(rows).expect("a row count fits u128")
}

/// Whether `bytes` are above `bound`, compared widened.
fn above(bytes: u64, bound: NonZeroU64) -> bool {
    u128::from(bytes) > u128::from(bound.get())
}

/// A part that is above its receiver's bound is cut, a single row above it is reported as such, and
/// every other part travels as it is. Each of the two sizes is judged by its own bound.
#[kani::proof]
fn a_part_is_cut_exactly_when_it_is_above_its_own_bound() {
    let case = SliceCase::symbolic();
    let bytes: u64 = kani::any();
    let decoded: bool = kani::any();
    let mut cursor = case.cursor();
    let fit = if decoded {
        cursor.fit_decoded(bytes)
    } else {
        cursor.fit_body(bytes)
    };
    let bound = match case.bounds {
        Some(bounds) if decoded => Some(bounds.relay_decoded_bytes),
        Some(bounds) => Some(bounds.relay_batch_bytes),
        None => None,
    };
    let refused = match bound {
        Some(bound) => above(bytes, bound),
        None => false,
    };

    let expected = if !refused {
        RelayPartFit::Fits
    } else if case.length == 1 {
        RelayPartFit::RowTooLarge
    } else {
        RelayPartFit::Cut
    };
    assert!(fit == expected, "only a part above its own bound is cut");
    assert!(case.starts_where_it_did(&cursor));
    assert!(
        cursor.bounds == case.bounds,
        "judging a part names no bound"
    );
    if fit == RelayPartFit::Cut {
        assert!(cursor.part_rows() >= 1, "a cut part still has a row");
        assert!(cursor.part_rows() < case.length, "a cut part is shorter");
    } else {
        assert!(cursor.part_rows() == case.length, "no other part changes");
    }

    let one_above = bound.is_some_and(|bound| u128::from(bytes) == u128::from(bound.get()) + 1);
    kani::cover!(
        bound.is_some_and(|bound| bound.get() == bytes) && fit == RelayPartFit::Fits,
        "a part of exactly its bound travels"
    );
    kani::cover!(
        one_above && decoded && fit == RelayPartFit::Cut,
        "a part that decodes into one byte more than its bound is cut"
    );
    kani::cover!(
        one_above && !decoded && fit == RelayPartFit::Cut,
        "a part whose body is one byte above its bound is cut"
    );
    kani::cover!(
        one_above && fit == RelayPartFit::RowTooLarge,
        "a single row one byte above its bound has no smaller part"
    );
    kani::cover!(
        bound.is_none() && bytes == u64::MAX,
        "a receiver that named no bound is asked first, whatever the size"
    );
    kani::cover!(
        case.length == usize::MAX && fit == RelayPartFit::Cut,
        "the longest batch is cut"
    );
}

/// A part that was refused without a bound is halved from the same row on, and a single row has no
/// smaller part.
#[kani::proof]
fn a_refused_part_is_halved_down_to_one_row() {
    let case = SliceCase::symbolic();
    let mut cursor = case.cursor();
    let cut = cursor.shrink();

    assert!(cut == (case.length > 1), "only a single row stays as it is");
    assert!(case.starts_where_it_did(&cursor));
    assert!(cursor.bounds == case.bounds, "a cut names no bound");
    let kept = wide(cursor.part_rows());
    let given = wide(case.length);
    if cut {
        assert!(kept >= 1, "a cut part still has a row");
        assert!(
            given == 2 * kept || given == 2 * kept + 1,
            "a cut keeps the first half of the part"
        );
    } else {
        assert!(kept == given, "a single row stays selected");
    }

    kani::cover!(case.length == 1, "a single row is refused");
    kani::cover!(case.length == 2, "two rows are cut into single ones");
    kani::cover!(case.length == 3, "an odd part is cut");
    kani::cover!(case.length == usize::MAX, "the longest batch is cut");
}

/// Every batch starts whole at its first row. Once a part is admitted, the next one starts at the
/// first row behind it, is never longer than the part that was taken, and never runs past the
/// batch. The batch ends exactly when no row is behind the admitted part.
#[kani::proof]
fn an_admitted_part_is_followed_by_the_rows_behind_it() {
    let rows: usize = kani::any();
    let started = RelaySliceCursor::new(rows);
    assert!(started.total_rows() == rows);
    assert!(
        started.admitted_rows() == 0,
        "a new batch has no row admitted"
    );
    assert!(started.part_rows() == rows, "a new batch is selected whole");
    assert!(started.bounds.is_none(), "a new batch has met no bound");

    let case = SliceCase::symbolic();
    let behind = case.behind();
    let mut cursor = case.cursor();
    cursor.admit();
    let next = wide(cursor.part_rows());

    assert!(cursor.total_rows() == case.rows);
    assert!(
        wide(cursor.admitted_rows()) == wide(case.admitted) + wide(case.length),
        "the next part starts right behind the admitted one"
    );
    assert!(cursor.bounds == case.bounds, "an admission names no bound");
    assert!(
        (cursor.admitted_rows() == cursor.total_rows()) == (behind == 0),
        "the batch ends exactly with its last row"
    );
    assert!(
        next == behind.min(wide(case.length)),
        "the next part has as many rows as the admitted one, or all that are left"
    );

    kani::cover!(rows == 0, "a batch without rows starts at its end");
    kani::cover!(behind == 0, "the last part ends the batch");
    kani::cover!(
        behind == 1 && case.length > 1,
        "a single row is left behind a longer part"
    );
    kani::cover!(
        behind == wide(case.length),
        "the rows left fill one more part exactly"
    );
    kani::cover!(
        case.length == usize::MAX,
        "the longest batch is admitted whole"
    );
}

/// A later part fits exactly the bounds of every refusal its batch met, so a receiver that names a
/// larger bound than an earlier one did loosens nothing. The position does not move.
#[kani::proof]
fn a_refusal_only_tightens_the_bounds_of_a_batch() {
    let case = SliceCase::symbolic();
    let named = any_bounds();
    let mut cursor = case.cursor();
    cursor.refuse(named);
    assert!(case.starts_where_it_did(&cursor));
    assert!(
        cursor.part_rows() == case.length,
        "a refusal alone cuts nothing"
    );

    let bytes: u64 = kani::any();
    let mut body = above(bytes, named.relay_batch_bytes);
    let mut decoded = above(bytes, named.relay_decoded_bytes);
    if let Some(earlier) = case.bounds {
        body |= above(bytes, earlier.relay_batch_bytes);
        decoded |= above(bytes, earlier.relay_decoded_bytes);
    }
    let Some(bounds) = cursor.bounds else {
        panic!("a batch keeps the bounds of its last refusal");
    };
    assert!(above(bytes, bounds.relay_batch_bytes) == body);
    assert!(above(bytes, bounds.relay_decoded_bytes) == decoded);

    kani::cover!(case.bounds.is_none(), "the first refusal names the bounds");
    kani::cover!(
        case.bounds.is_some_and(
            |earlier| earlier.relay_batch_bytes < named.relay_batch_bytes
                && earlier.relay_decoded_bytes > named.relay_decoded_bytes
        ),
        "a later refusal tightens one bound and would loosen the other"
    );
    kani::cover!(
        case.bounds == Some(named),
        "a refusal repeats the bounds of the one before it"
    );
}
