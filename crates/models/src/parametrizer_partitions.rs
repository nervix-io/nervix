//! Parametrizer partition declarations and the concrete layouts resolved before execution.
//!
//! Layer: vocabulary.
//! - **Owns.** Direct and inherited declarations, their kinds and what each kind writes, resolved
//!   nonzero layouts, and the division of a parametrizer's `MAX BRANCHES` into the shares of a
//!   layout's partitions.
//! - **Depends on.** Execution unit identities, scalar counts and archive/serialization traits.
//! - **Must not know.** Grammar, external brokers, registry decisions or runtime records.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the partition vocabulary declared above")
)]

use std::num::{NonZeroU16, NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{PartitionSeed, Unit, UnitKind};

/// The partitioning a parametrizer declaration requests. Inherited counts and their external
/// grouping are resolved from a committed topology before execution units are started. Its
/// [`ParametrizerPartitionsKind`] names the declaration without the count it writes.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::EnumDiscriminants,
)]
#[strum_discriminants(name(ParametrizerPartitionsKind), derive(strum::EnumIter))]
pub enum ParametrizerPartitions {
    Direct(NonZeroU16),
    Inherited,
    InheritedGrouped(NonZeroU16),
}

impl ParametrizerPartitions {
    pub const ONE: Self = Self::Direct(NonZeroU16::MIN);

    pub const fn declared_count(self) -> Option<NonZeroU16> {
        match self {
            Self::Direct(count) | Self::InheritedGrouped(count) => Some(count),
            Self::Inherited => None,
        }
    }

    pub const fn is_inherited(self) -> bool {
        matches!(self, Self::Inherited | Self::InheritedGrouped(_))
    }

    /// Direct declarations need no external observation to resolve their layout.
    pub const fn direct_layout(self) -> Option<ResolvedParametrizerPartitions> {
        match self {
            Self::Direct(count) => Some(ResolvedParametrizerPartitions::Direct(count)),
            Self::Inherited | Self::InheritedGrouped(_) => None,
        }
    }
}

impl std::fmt::Display for ParametrizerPartitions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct(count) => write!(formatter, "{count}"),
            Self::Inherited => formatter.write_str("INHERITED"),
            Self::InheritedGrouped(count) => write!(formatter, "{count} INHERITED"),
        }
    }
}

/// What a declaration of each kind writes, so that a reader offering the kinds before a count is
/// chosen, such as the web console's parametrizer form, keeps no table of its own.
impl ParametrizerPartitionsKind {
    /// Whether a declaration of this kind writes its partition count: `PARTITIONS <count>` and
    /// `PARTITIONS <count> INHERITED` do, while `PARTITIONS INHERITED` counts the transport
    /// partitions observed after the commit.
    pub const fn writes_count(self) -> bool {
        matches!(self, Self::Direct | Self::InheritedGrouped)
    }

    /// The declaration of this kind as a statement writes it after `PARTITIONS`, with `<count>`
    /// standing for the count it writes.
    pub const fn choice(self) -> &'static str {
        match self {
            Self::Direct => "<count>",
            Self::Inherited => "INHERITED",
            Self::InheritedGrouped => "<count> INHERITED",
        }
    }

    /// The declaration of this kind. A kind that writes a count takes it from `count`, which the
    /// inherited kind never calls, so a count it would refuse cannot refuse that declaration.
    pub fn declare<C>(
        self,
        count: impl FnOnce() -> error_stack::Result<NonZeroU16, C>,
    ) -> error_stack::Result<ParametrizerPartitions, C> {
        match self {
            Self::Direct => Ok(ParametrizerPartitions::Direct(count()?)),
            Self::Inherited => Ok(ParametrizerPartitions::Inherited),
            Self::InheritedGrouped => Ok(ParametrizerPartitions::InheritedGrouped(count()?)),
        }
    }
}

/// A resolved nonzero partition layout. Direct layouts use a key fingerprint seed; inherited
/// layouts use the external partition coordinate. Every relay of the parametrizer shares this
/// layout. An inherited declaration awaiting discovery is not a resolved layout.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum ResolvedParametrizerPartitions {
    Direct(NonZeroU16),
    Inherited(NonZeroU16),
}

impl ResolvedParametrizerPartitions {
    pub const ONE: Self = Self::Direct(NonZeroU16::MIN);

    pub const fn is_inherited(self) -> bool {
        matches!(self, Self::Inherited(_))
    }

    /// The resolved number of partitions.
    pub const fn count(self) -> NonZeroU16 {
        match self {
            Self::Direct(count) | Self::Inherited(count) => count,
        }
    }

    /// Whether the parametrizer is divided into several partitions.
    pub const fn is_partitioned(self) -> bool {
        self.count().get() > 1
    }

    /// The units a relay of this parametrizer is scheduled as: the one `Single` unit every graph
    /// without partitions has for a parametrizer of one partition, and one `Partition` unit per
    /// partition otherwise, in partition order.
    pub fn units(self) -> Vec<Unit> {
        if !self.is_partitioned() {
            return vec![Unit::SINGLE];
        }
        let count = self.count().get();
        (0..count)
            .map(|partition| Unit::partition(u32::from(partition)))
            .collect()
    }

    /// Whether a node this parametrizer divides is scheduled as `unit` under this count: the
    /// `Single` unit for one partition, and `Partition(0)` through `Partition(n - 1)` for n
    /// partitions.
    pub fn schedules(self, unit: Unit) -> bool {
        match unit.kind() {
            crate::UnitKind::Single => !self.is_partitioned(),
            crate::UnitKind::Partition(index) => {
                self.is_partitioned() && index < u32::from(self.count().get())
            }
            crate::UnitKind::Instance(_) => false,
        }
    }

    /// The units of a relay of this parametrizer that instance `instance` of an emitter with
    /// `instances` instances serves: every partition `p` with `p mod instances = instance`, and the
    /// `Single` unit of a parametrizer of one partition, which instance 0 serves. An unparametrized
    /// relay serves as a relay of a parametrizer of one partition.
    pub fn units_served_by(self, instance: u64, instances: std::num::NonZeroU64) -> Vec<Unit> {
        let mut served = Vec::new();
        for (ordinal, unit) in (0_u64..).zip(self.units()) {
            if ordinal % instances == instance {
                served.push(unit);
            }
        }
        served
    }

    /// The unit that owns a key whose seed is `seed`: the `Single` unit of a parametrizer of one
    /// partition, and `Partition(seed mod n)` of a parametrizer of n partitions.
    pub fn unit_of(self, seed: PartitionSeed) -> Unit {
        if !self.is_partitioned() {
            return Unit::SINGLE;
        }
        let count = u64::from(self.count().get());
        let partition = seed.get() % count;
        Unit::partition(
            u32::try_from(partition)
                .assured("a remainder modulo a 16-bit count is below that count"),
        )
    }

    /// Whether a key this layout gives to `unit` can be one that `next` gives to `target`.
    ///
    /// Each layout places a key by the remainder its seed leaves when it is divided by the number
    /// of partitions. Two remainders belong to one seed exactly when they agree in the greatest
    /// common divisor of the two numbers.
    pub fn may_move(self, unit: Unit, next: Self, target: Unit) -> bool {
        let mut shared = u32::from(self.count().get());
        let mut divisor = u32::from(next.count().get());
        while divisor != 0 {
            (shared, divisor) = (divisor, shared % divisor);
        }
        Self::remainder(unit) % shared == Self::remainder(target) % shared
    }

    /// The remainder the seeds of the keys of `unit` leave: its partition number, and none for the
    /// one unit of a parametrizer that divides nothing.
    fn remainder(unit: Unit) -> u32 {
        match unit.kind() {
            crate::UnitKind::Partition(index) => index,
            crate::UnitKind::Single | crate::UnitKind::Instance(_) => 0,
        }
    }
}

/// A parametrizer's `MAX BRANCHES` divided among the partitions of a resolved layout.
///
/// `MAX BRANCHES` is the parametrizer's total across all its partitions, whatever their count.
/// Partition `i` of `P` holds `floor(N / P)` branches, plus one when `i < N mod P`, so the shares
/// add up to exactly `N`. Every partition needs room for one branch: a declaration with fewer
/// branches than partitions is refused before it commits, but an inherited count is observed only
/// after the commit and may exceed `N`. Every partition of such a layout holds one branch, so the
/// parametrizer then holds up to one branch per partition, more than its `N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BranchShares {
    total: NonZeroU64,
    partitions: ResolvedParametrizerPartitions,
}

/// Consecutive partitions that hold the same share: `first` through `last`, both included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BranchShareGroup {
    pub share: NonZeroU64,
    pub first: u32,
    pub last: u32,
}

/// `MAX BRANCHES` divided by a partition count: what every partition holds, and how many of the
/// first partitions hold one branch more.
struct BranchDivision {
    quotient: u64,
    remainder: u64,
}

impl BranchShares {
    /// The shares of a parametrizer whose `MAX BRANCHES` is `total` across `partitions`.
    pub const fn new(total: NonZeroU64, partitions: ResolvedParametrizerPartitions) -> Self {
        Self { total, partitions }
    }

    /// The parametrizer's declared `MAX BRANCHES`.
    pub const fn total(self) -> NonZeroU64 {
        self.total
    }

    /// The layout the total is divided among.
    pub const fn partitions(self) -> ResolvedParametrizerPartitions {
        self.partitions
    }

    /// The share of the partition numbered `index` from zero, or none for an index the layout has
    /// no partition for.
    pub fn of_partition(self, index: u32) -> Option<NonZeroU64> {
        let count = self.partitions.count();
        Self::partition_share(index, count, || Self::division(self.total, count))
    }

    /// Resolve the share for an index, dividing the total only for indices the layout holds.
    fn partition_share(
        index: u32,
        count: NonZeroU16,
        divide: impl FnOnce() -> BranchDivision,
    ) -> Option<NonZeroU64> {
        let index = u64::from(index);
        if index >= u64::from(count.get()) {
            return None;
        }
        let division = divide();
        let share = if index < division.remainder {
            division.quotient.checked_add(1).assured(
                "a partition holds one branch above the quotient only while the division leaves a \
                 remainder, so the quotient is below the total it divides",
            )
        } else {
            division.quotient
        };
        Some(Self::at_least_one(share))
    }

    /// The share of `unit` when the layout schedules it: the one `Single` unit of a layout of one
    /// partition holds the whole total, and `Partition(i)` holds partition `i`'s share. A unit the
    /// layout does not schedule holds no share of it.
    pub fn of_unit(self, unit: Unit) -> Option<NonZeroU64> {
        self.unit_share(unit, |index| self.of_partition(index))
    }

    fn unit_share(
        self,
        unit: Unit,
        partition_share: impl FnOnce(u32) -> Option<NonZeroU64>,
    ) -> Option<NonZeroU64> {
        if !self.partitions.schedules(unit) {
            return None;
        }
        match unit.kind() {
            UnitKind::Single => Some(self.total),
            UnitKind::Partition(index) => partition_share(index),
            UnitKind::Instance(_) => None,
        }
    }

    /// Whether the layout has more partitions than `MAX BRANCHES`, which only an observed
    /// inherited count can have: every partition then holds one branch, and the parametrizer
    /// holds more branches than its `MAX BRANCHES`.
    pub fn exceeds_total(self) -> bool {
        u64::from(self.partitions.count().get()) > self.total.get()
    }

    /// The most live branches the parametrizer holds across its partitions: its `MAX BRANCHES`, or
    /// its partition count when the layout has more partitions than that.
    pub fn effective_total(self) -> NonZeroU64 {
        let partitions = NonZeroU64::from(self.partitions.count());
        if partitions > self.total {
            partitions
        } else {
            self.total
        }
    }

    /// The partitions grouped by their share, in partition order. The first `N mod P` partitions
    /// hold one branch more than the rest, so there are at most two groups, and one when every
    /// partition holds the same share.
    pub fn groups(self) -> Vec<BranchShareGroup> {
        let count = self.partitions.count();
        Self::grouped_shares(count, Self::division(self.total, count))
    }

    fn grouped_shares(count: NonZeroU16, division: BranchDivision) -> Vec<BranchShareGroup> {
        let count = u32::from(count.get());
        let last = count
            .checked_sub(1)
            .assured("a resolved layout has at least one partition");
        if division.quotient == 0 || division.remainder == 0 {
            return vec![BranchShareGroup {
                share: Self::at_least_one(division.quotient),
                first: 0,
                last,
            }];
        }
        let larger = u32::try_from(division.remainder)
            .assured("a remainder modulo a 16-bit partition count fits 32 bits");
        let larger_share = division.quotient.checked_add(1).assured(
            "the quotient of a division that leaves a remainder is below the total it divides",
        );
        vec![
            BranchShareGroup {
                share: Self::at_least_one(larger_share),
                first: 0,
                last: larger
                    .checked_sub(1)
                    .assured("a division that leaves a remainder leaves at least one"),
            },
            BranchShareGroup {
                share: Self::at_least_one(division.quotient),
                first: larger,
                last,
            },
        ]
    }

    /// The most branches instance `instance` of an emitter with `instances` instances serves: the
    /// shares of the partitions it serves, which are every partition `p` with
    /// `p mod instances = instance`, added up. An instance no partition is dealt to serves none.
    pub fn of_instance(self, instance: u64, instances: NonZeroU64) -> u64 {
        let mut branches = 0_u64;
        for group in self.groups() {
            let end = u64::from(group.last)
                .checked_add(1)
                .assured("a 32-bit partition index has a successor in 64 bits");
            let dealt = Self::dealt_below(end, instance, instances)
                .checked_sub(Self::dealt_below(
                    u64::from(group.first),
                    instance,
                    instances,
                ))
                .assured("no fewer partitions lie below the end of a group than below its start");
            let held = dealt
                .checked_mul(group.share.get())
                .assured("a group holds no more than the effective total, which fits 64 bits");
            branches = branches
                .checked_add(held)
                .assured("the groups hold the effective total between them, which fits 64 bits");
        }
        branches
    }

    /// How many partitions instance `instance` of an emitter with `instances` instances serves:
    /// every partition `p` with `p mod instances = instance`.
    pub fn partitions_of_instance(self, instance: u64, instances: NonZeroU64) -> u64 {
        let partitions = u64::from(self.partitions.count().get());
        Self::dealt_below(partitions, instance, instances)
    }

    /// How many of the partitions numbered below `end` are dealt to `instance` when they are dealt
    /// to `instances` in turn.
    fn dealt_below(end: u64, instance: u64, instances: NonZeroU64) -> u64 {
        if instance >= instances.get() {
            return 0;
        }
        match end.checked_sub(instance) {
            Some(from_its_first) => from_its_first.div_ceil(instances.get()),
            None => 0,
        }
    }

    /// Euclidean division uses the declared total and the positive count without adjustment.
    fn division(total: NonZeroU64, count: NonZeroU16) -> BranchDivision {
        let total = total.get();
        let partitions = u64::from(count.get());
        BranchDivision {
            quotient: total / partitions,
            remainder: total % partitions,
        }
    }

    /// A partition that the division of `MAX BRANCHES` leaves nothing still holds one branch:
    /// every partition needs room for one.
    fn at_least_one(share: u64) -> NonZeroU64 {
        match NonZeroU64::new(share) {
            Some(share) => share,
            None => NonZeroU64::MIN,
        }
    }
}

/// Renders the shares as `DESCRIBE PARAMETRIZER` shows them, grouping the partitions that hold the
/// same share: `3 in partitions 0-1, 2 in partitions 2-3`, or `100 in partition 0` for a layout of
/// one partition.
impl std::fmt::Display for BranchShares {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (position, group) in self.groups().into_iter().enumerate() {
            if position > 0 {
                formatter.write_str(", ")?;
            }
            if group.first == group.last {
                write!(formatter, "{} in partition {}", group.share, group.first)?;
            } else {
                write!(
                    formatter,
                    "{} in partitions {}-{}",
                    group.share, group.first, group.last
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "parametrizer_partitions_tests.rs"]
mod tests;

#[cfg(kani)]
mod kani_proofs;
