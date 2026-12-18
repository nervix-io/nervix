//! Full-width proofs of the branch shares of a resolved parametrizer layout.
//!
//! Layer: test harness.
//!
//! - **Owns.** The arithmetic and unit selection claims for branch shares.
//! - **Depends on.** Resolved partition layouts, execution units and the production share rule.
//! - **Must not know.** How a layout is resolved or where shares are enforced.

use std::num::{NonZeroU16, NonZeroU64};

use meticulous::OptionExt as _;

use super::{BranchDivision, BranchShareGroup, BranchShares, ResolvedParametrizerPartitions};
use crate::Unit;

struct LayoutCase {
    total: NonZeroU64,
    count: NonZeroU16,
    inherited: bool,
}

impl LayoutCase {
    fn symbolic() -> Self {
        let total = kani::any_where(|total: &u64| *total != 0);
        let count = kani::any_where(|count: &u16| *count != 0);
        Self {
            total: NonZeroU64::new(total).verified("the model only represents positive totals"),
            count: NonZeroU16::new(count).verified("a resolved layout has a positive count"),
            inherited: kani::any(),
        }
    }

    fn shares(&self) -> BranchShares {
        let layout = if self.inherited {
            ResolvedParametrizerPartitions::Inherited(self.count)
        } else {
            ResolvedParametrizerPartitions::Direct(self.count)
        };
        BranchShares::new(self.total, layout)
    }
}

struct DivisionCase {
    count: NonZeroU16,
    quotient: u64,
    remainder: u64,
}

impl DivisionCase {
    fn symbolic() -> Self {
        let count = kani::any_where(|count: &u16| *count != 0);
        let quotient: u64 = kani::any();
        let remainder: u16 = kani::any();
        kani::assume(remainder < count);
        // A positive dividend can neither give (0, 0) nor leave a remainder
        // when its quotient already equals the largest possible dividend.
        kani::assume(quotient != 0 || remainder != 0);
        kani::assume(quotient != u64::MAX || remainder == 0);
        Self {
            count: NonZeroU16::new(count).verified("a resolved layout has a positive count"),
            quotient,
            remainder: u64::from(remainder),
        }
    }

    fn division(&self) -> BranchDivision {
        BranchDivision {
            quotient: self.quotient,
            remainder: self.remainder,
        }
    }

    fn share(&self, index: u32) -> Option<NonZeroU64> {
        BranchShares::partition_share(index, self.count, || self.division())
    }
}

#[kani::proof]
fn resolved_layout_reports_its_effective_limit() {
    let case = LayoutCase::symbolic();
    let shares = case.shares();
    let total = case.total.get();
    let count = u64::from(case.count.get());

    kani::cover!(total == 1 && count == 1, "one branch in one partition");
    kani::cover!(
        total == u64::MAX && case.count == NonZeroU16::MAX,
        "largest total and partition count"
    );
    kani::cover!(
        case.inherited && total < count,
        "inherited count exceeds the total"
    );
    assert!(shares.total() == case.total);
    assert!(shares.partitions().count() == case.count);
    assert!(shares.effective_total().get() == total.max(count));
    assert!(shares.exceeds_total() == (total < count));

    let single = BranchShares::division(case.total, NonZeroU16::MIN);
    assert!(single.quotient == total);
    assert!(single.remainder == 0);
    let largest = BranchShares::division(NonZeroU64::MAX, NonZeroU16::MAX);
    assert!(largest.quotient == u64::MAX / u64::from(u16::MAX));
    assert!(largest.remainder == 0);
}

#[kani::proof]
fn partition_shares_follow_the_floor_and_remainder() {
    let case = DivisionCase::symbolic();
    let index: u32 = kani::any();
    let actual = case.share(index);
    let ordinal = u128::from(index);
    let quotient = u128::from(case.quotient);
    let remainder = u128::from(case.remainder);
    let count = u128::from(case.count.get());

    kani::cover!(remainder == 0 && ordinal < count, "even division");
    kani::cover!(remainder > 0 && ordinal < count, "uneven division");
    kani::cover!(
        remainder > 0 && ordinal + 1 == remainder,
        "last partition entitled to the remainder"
    );
    kani::cover!(
        remainder > 0 && ordinal == remainder,
        "first partition after the remainder"
    );
    kani::cover!(ordinal + 1 == count, "last partition in the layout");
    kani::cover!(ordinal == count, "first partition outside the layout");
    kani::cover!(
        quotient == 0 && ordinal < count,
        "every partition has room when the declared total is too small"
    );
    kani::cover!(index == u32::MAX, "largest partition index");

    if ordinal >= count {
        assert!(actual.is_none(), "an index outside the layout has no share");
    } else {
        let Some(share) = actual else {
            panic!("every index in the layout has a share");
        };
        let rounded = quotient + u128::from(ordinal < remainder);
        assert!(
            u128::from(share.get()) == rounded.max(1),
            "every partition receives the prescribed positive share"
        );
    }
}

#[kani::proof]
fn only_scheduled_units_hold_a_share() {
    let case = LayoutCase::symbolic();
    let shares = case.shares();
    let count = u32::from(case.count.get());
    let index: u32 = kani::any();
    let instance_index = kani::any_where(|index: &u64| *index <= Unit::MAX_INSTANCE_INDEX);
    let instance = Unit::try_instance(instance_index);

    kani::cover!(count == 1 && !case.inherited, "single direct unit");
    kani::cover!(count == 1 && case.inherited, "single inherited unit");
    kani::cover!(count > 1 && index < count, "scheduled partition unit");
    kani::cover!(count > 1 && index == count, "unscheduled partition unit");
    kani::cover!(
        instance_index == Unit::MAX_INSTANCE_INDEX,
        "largest representable instance unit"
    );

    let expected_single = if count == 1 { Some(case.total) } else { None };
    let actual_single = shares.unit_share(Unit::SINGLE, |_| panic!("single unit has no index"));
    assert!(actual_single == expected_single);
    let mut requested = None;
    let partition_share = NonZeroU64::new(kani::any());
    let actual = shares.unit_share(Unit::partition(index), |partition| {
        requested = Some(partition);
        partition_share
    });
    if count > 1 && index < count {
        assert!(requested == Some(index));
        assert!(actual == partition_share);
    } else {
        assert!(requested.is_none());
        assert!(actual.is_none());
    }
    let Ok(instance) = instance else {
        panic!("a representable instance index constructs an instance");
    };
    let actual_instance = shares.unit_share(instance, |_| panic!("instance has no partition"));
    assert!(actual_instance.is_none());
}

struct GroupTerms {
    partitions: u128,
    extra_branches: u128,
}

fn group_terms(group: &BranchShareGroup, case: &DivisionCase) -> GroupTerms {
    assert!(group.first <= group.last, "a share group is nonempty");
    assert!(case.share(group.first) == Some(group.share));
    assert!(case.share(group.last) == Some(group.share));
    let partitions = u128::from(group.last) + 1 - u128::from(group.first);
    let share = u128::from(group.share.get());
    let quotient = u128::from(case.quotient);
    assert!(share >= quotient, "no share is below the quotient");
    let extra = share - quotient;
    assert!(
        extra <= 1,
        "each partition adds at most one branch to the quotient"
    );
    let extra_branches = if extra == 1 { partitions } else { 0 };
    GroupTerms {
        partitions,
        extra_branches,
    }
}

#[kani::proof]
fn groups_cover_the_layout_and_sum_to_its_effective_total() {
    let case = DivisionCase::symbolic();
    let quotient = u128::from(case.quotient);
    let remainder = u128::from(case.remainder);
    let count = u128::from(case.count.get());
    let groups = BranchShares::grouped_shares(case.count, case.division());

    kani::cover!(groups.len() == 1, "one run of equal shares");
    kani::cover!(groups.len() == 2, "larger and smaller shares form two runs");
    kani::cover!(
        quotient == 0,
        "one branch per partition after the inherited count grows"
    );

    let terms = match groups.as_slice() {
        [group] => {
            assert!(quotient == 0 || remainder == 0);
            assert!(group.first == 0);
            assert!(u128::from(group.last) + 1 == count);
            group_terms(group, &case)
        }
        [larger, smaller] => {
            assert!(quotient > 0 && remainder > 0);
            assert!(larger.first == 0);
            assert!(u128::from(larger.last) + 1 == u128::from(smaller.first));
            assert!(u128::from(smaller.first) == remainder);
            assert!(u128::from(smaller.last) + 1 == count);
            let larger = group_terms(larger, &case);
            let smaller = group_terms(smaller, &case);
            GroupTerms {
                partitions: larger.partitions + smaller.partitions,
                extra_branches: larger.extra_branches + smaller.extra_branches,
            }
        }
        _ => panic!("a layout has one or two runs of equal shares"),
    };

    // Compare the closed form by its factors. The group's contribution is its
    // width times q plus one more per partition if it holds the larger share.
    // Thus the exact sum r * (q + 1) + (P - r) * q has P copies of q and r extras.
    // For q == 0, all P partitions have an extra, so the sum is P.
    // Both weighted sums fit in u128 because P is at most u16::MAX and q at most u64::MAX.
    let expected_extra = if quotient == 0 { count } else { remainder };
    assert!(
        terms.partitions == count,
        "the groups contain every partition"
    );
    assert!(
        terms.extra_branches == expected_extra,
        "the groups assign the exact number of extra branches"
    );
}
