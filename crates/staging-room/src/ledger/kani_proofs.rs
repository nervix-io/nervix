//! The arithmetic of the area's decisions at every width.

use std::num::NonZeroU64;

use meticulous::OptionExt as _;

use super::Totals;

/// Every state the ledger can bring its totals to: nothing is given or promised beyond the area,
/// and kept and leaving copies are part of what files hold.
fn any_totals() -> Totals {
    let totals = Totals {
        area: kani::any(),
        held: kani::any(),
        promised: kani::any(),
        kept: kani::any(),
        leaving: kani::any(),
    };
    kani::assume(totals.area > 0);
    kani::assume(totals.held <= totals.area && totals.promised <= totals.area);
    kani::assume(totals.kept <= totals.held);
    kani::assume(totals.leaving <= totals.held - totals.kept);
    totals
}

/// A file is given room exactly when it fits, and then the area holds no more than it has.
#[kani::proof]
fn a_file_is_given_room_exactly_when_it_fits() {
    let mut totals = any_totals();
    let blocks: u64 = kani::any();
    let before = totals;
    let fits = totals.fits(blocks);
    kani::cover!(fits && blocks == totals.area, "the whole area at once");
    kani::cover!(
        !fits && blocks == totals.area - totals.held + 1,
        "one block too many"
    );
    kani::cover!(fits && blocks == u64::MAX, "the widest file");
    assert_eq!(
        fits,
        u128::from(before.held) + u128::from(blocks) <= u128::from(before.area)
    );
    if fits {
        totals.hold(blocks);
        assert!(totals.held <= totals.area);
        assert_eq!(totals.held, before.held + blocks);
        assert_eq!(
            Totals {
                held: before.held,
                ..totals
            },
            before
        );
    }
}

/// A promise is made exactly when the area can keep it beside every other one, and still fit the
/// file that has waited longest.
#[kani::proof]
fn a_promise_is_made_exactly_when_all_can_be_kept() {
    let mut totals = any_totals();
    let blocks: u64 = kani::any();
    let waiting: u64 = kani::any();
    let before = totals;
    let can = totals.can_promise(blocks, waiting);
    let needed = u128::from(before.promised) + u128::from(blocks) + u128::from(waiting);
    kani::cover!(
        can && needed == u128::from(before.area),
        "an exact fit beside a waiting file"
    );
    kani::cover!(
        !can && needed == u128::from(before.area) + 1,
        "one block too many"
    );
    kani::cover!(
        !can && blocks.checked_add(waiting).is_none(),
        "a sum no u64 holds"
    );
    assert_eq!(can, needed <= u128::from(before.area));
    if can {
        totals.promise(blocks);
        assert!(totals.promised <= totals.area);
        assert!(
            totals.certain(waiting),
            "the waiting file still fits one day"
        );
    }
}

/// A file called certain fits once only the claims hold room, whatever part of their promises they
/// hold.
#[kani::proof]
fn a_certain_file_fits_once_the_other_files_end() {
    let totals = any_totals();
    let blocks: u64 = kani::any();
    let held_by_claims: u64 = kani::any();
    kani::assume(held_by_claims <= totals.promised);
    let later = Totals {
        held: held_by_claims,
        kept: 0,
        leaving: 0,
        ..totals
    };
    let certain = totals.certain(blocks);
    kani::cover!(
        certain && blocks > 0 && blocks == totals.area - totals.promised,
        "exactly what nobody was promised"
    );
    kani::cover!(
        !certain && later.fits(blocks),
        "a file that fits only while the claims hold less"
    );
    if certain {
        assert!(later.fits(blocks));
    }
}

/// Kept copies are given up exactly while the room they leave is still needed and one is left.
#[kani::proof]
fn a_kept_copy_is_given_up_exactly_while_its_room_is_needed() {
    let mut totals = any_totals();
    let blocks: u64 = kani::any();
    let before = totals;
    let needed = totals.needs_a_kept_copy(blocks);
    let soon = u128::from(before.area) - u128::from(before.held) + u128::from(before.leaving);
    kani::cover!(needed && blocks == before.area, "every copy has to go");
    kani::cover!(
        !needed && u128::from(blocks) == soon,
        "what leaves is enough"
    );
    kani::cover!(!needed && u128::from(blocks) > soon, "no copy is left");
    assert_eq!(needed, before.kept > 0 && u128::from(blocks) > soon);
    assert_eq!(
        totals.fits_without_kept(blocks),
        u128::from(blocks) <= soon + u128::from(before.kept)
    );
    if needed {
        let copy: u64 = kani::any();
        kani::assume(copy > 0 && copy <= before.kept);
        totals.gave_up(copy);
        assert_eq!(
            totals.held, before.held,
            "it holds its room until it leaves"
        );
        totals.release(copy);
        totals.left(copy);
        assert_eq!(totals.leaving, before.leaving);
        assert_eq!(totals.kept, before.kept - copy);
        assert_eq!(totals.held, before.held - copy);
    }
}

/// The area is built from its size alone.
#[kani::proof]
fn an_empty_area_has_all_its_room() {
    let area: u64 = kani::any();
    kani::assume(area > 0);
    let totals = Totals::of(NonZeroU64::new(area).assured("the proof assumes a positive area"));
    kani::cover!(area == 1, "one block");
    kani::cover!(area == u64::MAX, "the widest area");
    assert!(totals.fits(area) && totals.certain(area) && totals.can_promise(area, 0));
    assert_eq!(totals.area(), area);
}
