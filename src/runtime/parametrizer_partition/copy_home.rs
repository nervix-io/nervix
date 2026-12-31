//! Where a unit's copy of a key's state belongs while records of the key can reach several
//! partitions.
//!
//! Layer: data plane.
//!
//! - **Owns.** The decision, from the tables the partitions publish, whether a copy a unit holds
//!   belongs to the unit's own partition, to another one that took the key's branch over, or to
//!   none that a table names, and which tables this node reads from their owners before it can tell.
//!   Whether a copy that a unit gave out stays with it after all. The key as the partition that goes
//!   on with the copy's branch names it.
//! - **Depends on.** The installed partition services, the tables they show, how one is read from its
//!   owner and whether that owner is lost, the transition a unit's plan carries, and the numbers of
//!   the lifetimes that begin in a partition epoch.
//! - **Must not know.** How a copy moves, who waits for it, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_branches::EpochLifetimes;
use nervix_models::InheritedPartitionOrigin;
use tracing::debug;

use super::*;

/// A copy of a key's state that a unit holds, as far as the copy tells which branch it is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum HeldCopy {
    /// State of the branch with this lifetime.
    Branch(u64),
    /// State that names no lifetime, as a materialized row does, and that a record of the current
    /// epoch has reached. Whatever branch goes on in the holder's partition wrote it.
    Reached,
    /// State that names no lifetime and that no record of the current epoch has reached. Its branch
    /// began before the change.
    Former,
}

/// Whether a copy a holding unit keeps belongs to its own partition, to a partition other than the
/// claimant asking for it, or may be given to or forgotten for that claimant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum HeldCopyDisposition {
    /// The holder's own partition goes on with the copy's branch.
    KeptHere,
    /// Another partition besides the claimant goes on with the copy's branch, so the holder refuses
    /// this claimant without confirming the copy locally.
    KeptForAnother,
    /// No other partition's table claims the copy over the claimant.
    ForClaimant,
}

impl HeldCopyDisposition {
    /// Whether the holder keeps the copy rather than releasing or forgetting it for the claimant.
    pub(in crate::runtime) fn is_kept(self) -> bool {
        !matches!(self, Self::ForClaimant)
    }
}

/// Where a copy that a unit holds belongs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CopyHome {
    /// To the unit that holds it, whose partition goes on with the branch.
    Here,
    /// To another unit, whose partition took the branch over.
    Elsewhere(UsedBranch),
    /// That takes the table of this partition, which this node has yet to read.
    Unread(Unit),
    /// To no unit that a table names: no record of the current epoch has shown where the branch goes
    /// on, its partition is giving it away, or it has ended.
    Unplaced,
}

/// A partition that goes on with the branch a unit holds a copy of, with the key as that partition's
/// table names it. A claim that moves the copy there names the key so.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct KeyInUse {
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) key: BranchKey,
    /// The lifetime the table names the key in.
    pub(in crate::runtime) incarnation: u64,
}

/// One candidate materialized row examined during an origin-selected read for a record in
/// `reader_unit` at `reader_epoch`.
pub(in crate::runtime) struct MaterializedRowCandidate<'a> {
    pub(in crate::runtime) domain: &'a DomainName,
    pub(in crate::runtime) parametrizer: &'a ParametrizerName,
    pub(in crate::runtime) reader_unit: Unit,
    pub(in crate::runtime) reader_epoch: PartitionEpochNumber,
    pub(in crate::runtime) key: &'a BranchKey,
    pub(in crate::runtime) candidate_unit: Unit,
    pub(in crate::runtime) candidate_origin: Option<nervix_models::InheritedPartitionOrigin>,
}

/// A key's branch that goes on in a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct UsedBranch {
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) incarnation: u64,
}

/// What the table of one partition says about a key, as this node sees that table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableWord {
    /// This node has yet to read the table.
    Unread,
    /// The partition has no branch of the key.
    Nothing,
    /// The branch of this lifetime goes on in the partition. The current count places the key there,
    /// or a record of the current epoch showed that it does.
    Placed(u64),
    /// The partition has had the branch of this lifetime since before the change, and no record has
    /// shown yet where the branch goes on.
    Pending(u64),
    /// The partition gave the branch of this lifetime away, and has it only until it is told to
    /// forget it.
    GivenAway(u64),
}

/// The word of one partition's table about a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionWord {
    unit: Unit,
    word: TableWord,
}

/// The branch whose partition is sought, for a copy that its holder's own partition does not go on
/// with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SoughtBranch {
    Lifetime(u64),
    /// Any branch from before the change, as long as only one partition goes on with one. The branch
    /// a holder's partition begins anew during the change is another one.
    BeforeChange,
}

impl SoughtBranch {
    /// Whether `word` says that a partition goes on with the branch sought.
    fn matches(self, word: TableWord, begun_now: EpochLifetimes) -> bool {
        match (self, word) {
            (Self::Lifetime(sought), TableWord::Placed(incarnation)) => incarnation == sought,
            (Self::BeforeChange, TableWord::Placed(incarnation)) => !begun_now.include(incarnation),
            (
                _,
                TableWord::Unread
                | TableWord::Nothing
                | TableWord::Pending(_)
                | TableWord::GivenAway(_),
            ) => false,
        }
    }
}

impl HeldCopy {
    /// A row, which names no lifetime, that the unit of `transition` holds under `key`. The key
    /// carries the origin of the last record that reached the row.
    pub(in crate::runtime) fn under(key: &BranchKey, transition: &UnitPartitionTransition) -> Self {
        Self::of_origin(key.inherited_origin(), transition.epoch)
    }

    /// Classifies the saved row's origin without needing its full key.
    pub(in crate::runtime) fn of_origin(
        origin: Option<InheritedPartitionOrigin>,
        epoch: PartitionEpochNumber,
    ) -> Self {
        match origin {
            Some(origin) if origin.epoch == epoch => Self::Reached,
            Some(_) | None => Self::Former,
        }
    }

    /// Whether the copy is of the branch with `lifetime`, which goes on in its holder's partition.
    fn is_of(self, lifetime: u64, begun_now: EpochLifetimes) -> bool {
        match self {
            Self::Branch(held) => held == lifetime,
            Self::Reached => true,
            Self::Former => !begun_now.include(lifetime),
        }
    }

    /// Whether the table of another partition, which says `word`, names the copy's branch as one that
    /// goes on there. A row that a record of the current epoch reached is of the branch its holder's
    /// partition goes on with, so no other table tells anything about it.
    fn went_on_as(self, word: TableWord, begun_now: EpochLifetimes) -> bool {
        match (self, word) {
            (Self::Reached, _) => false,
            (Self::Branch(_) | Self::Former, TableWord::Placed(lifetime)) => {
                self.is_of(lifetime, begun_now)
            }
            (
                Self::Branch(_) | Self::Former,
                TableWord::Unread
                | TableWord::Nothing
                | TableWord::Pending(_)
                | TableWord::GivenAway(_),
            ) => false,
        }
    }

    /// Where the copy belongs, by what the table of its holder's partition says, `own`, and what the
    /// tables of the `others` say. `begun_now` numbers the lifetimes that began during the change.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller's iterator reads one published table for each \
                                   other partition of the committed count")
    )]
    fn home(
        self,
        begun_now: EpochLifetimes,
        own: PartitionWord,
        others: impl IntoIterator<Item = PartitionWord>,
    ) -> CopyHome {
        let mut unread = None;
        let sought = match (self, own.word) {
            // Whether another table names the branch's lifetime does not depend on this one.
            (Self::Branch(held), TableWord::Unread) => {
                unread = Some(own.unit);
                SoughtBranch::Lifetime(held)
            }
            (Self::Reached | Self::Former, TableWord::Unread) => {
                return CopyHome::Unread(own.unit);
            }
            (_, TableWord::Placed(lifetime)) if self.is_of(lifetime, begun_now) => {
                return CopyHome::Here;
            }
            // The copy is of the branch that is still pending here.
            (Self::Reached | Self::Former, TableWord::Pending(_)) => return CopyHome::Unplaced,
            (Self::Reached | Self::Former, TableWord::GivenAway(lifetime)) => {
                SoughtBranch::Lifetime(lifetime)
            }
            (Self::Reached | Self::Former, TableWord::Placed(_) | TableWord::Nothing) => {
                SoughtBranch::BeforeChange
            }
            (Self::Branch(held), _) => SoughtBranch::Lifetime(held),
        };
        let mut found = None;
        for other in others {
            match (other.word, sought) {
                (TableWord::Unread, _) => {
                    unread.get_or_insert(other.unit);
                }
                (TableWord::Placed(incarnation), SoughtBranch::Lifetime(sought)) => {
                    if incarnation == sought {
                        return CopyHome::Elsewhere(UsedBranch {
                            unit: other.unit,
                            incarnation,
                        });
                    }
                }
                (TableWord::Placed(incarnation), SoughtBranch::BeforeChange) => {
                    if begun_now.include(incarnation) {
                        continue;
                    }
                    if found.is_some() {
                        // Two partitions go on with a branch from before the change, and the copy
                        // does not tell which of the two is its own.
                        return CopyHome::Unplaced;
                    }
                    found = Some(UsedBranch {
                        unit: other.unit,
                        incarnation,
                    });
                }
                (TableWord::Nothing | TableWord::Pending(_) | TableWord::GivenAway(_), _) => {}
            }
        }
        if let Some(unit) = unread {
            return CopyHome::Unread(unit);
        }
        match found {
            Some(used) => CopyHome::Elsewhere(used),
            None => CopyHome::Unplaced,
        }
    }

    /// Whether `self`, held by `own.unit`, stays for `own.unit`, stays for another partition
    /// besides `claimant`, or may be given to or forgotten for `claimant`.
    fn disposition_for_claimant(
        self,
        begun_now: EpochLifetimes,
        own: PartitionWord,
        claimant: Unit,
        others: &[PartitionWord],
    ) -> HeldCopyDisposition {
        match self.home(begun_now, own, others.iter().copied()) {
            CopyHome::Here => HeldCopyDisposition::KeptHere,
            CopyHome::Elsewhere(used) if used.unit != claimant => {
                HeldCopyDisposition::KeptForAnother
            }
            CopyHome::Elsewhere(_) => HeldCopyDisposition::ForClaimant,
            CopyHome::Unread(_) | CopyHome::Unplaced => {
                // For a branch copy or a row whose holder's table names a given-away lifetime,
                // `home` already returned `Elsewhere` as soon as any other table named that
                // lifetime. For a former row without a given-away lifetime, `home` can still return
                // `Unplaced` (two partitions go on with a branch from before the change) or
                // `Unread` (one goes on with one while a third table is unread). If another
                // partition besides `claimant` goes on with a branch from before the change and
                // `claimant` does not, `claimant` cannot take or forget it.
                if self != Self::Former || matches!(own.word, TableWord::GivenAway(_)) {
                    return HeldCopyDisposition::ForClaimant;
                }
                let claimant_word = match others.iter().find(|other| other.unit == claimant) {
                    Some(other) => other.word,
                    None => TableWord::Nothing,
                };
                if SoughtBranch::BeforeChange.matches(claimant_word, begun_now) {
                    return HeldCopyDisposition::ForClaimant;
                }
                if others.iter().any(|other| {
                    other.unit != claimant
                        && SoughtBranch::BeforeChange.matches(other.word, begun_now)
                }) {
                    HeldCopyDisposition::KeptForAnother
                } else {
                    HeldCopyDisposition::ForClaimant
                }
            }
        }
    }
}

impl CopyHome {
    /// Whether the copy is another unit's, or may be, as far as this node can tell now.
    pub(in crate::runtime) fn may_be_elsewhere(self) -> bool {
        match self {
            Self::Elsewhere(_) | Self::Unread(_) => true,
            Self::Here | Self::Unplaced => false,
        }
    }
}

impl Runtime {
    /// Where the `copy` of `key`'s state that the unit of `transition` holds belongs now, by the
    /// tables this node sees.
    pub(in crate::runtime) fn copy_home(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> CopyHome {
        let mut others = transition.partitions_for(key);
        others.retain(|unit| *unit != transition.unit);
        let word_of = |unit: Unit| PartitionWord {
            unit,
            word: self.table_word(domain, transition, unit, key),
        };
        copy.home(
            EpochLifetimes::of(transition.epoch),
            word_of(transition.unit),
            others.into_iter().map(word_of),
        )
    }

    /// Whether the `copy` of `key`'s state that the unit of `transition` holds stays here for its
    /// own partition, stays for another partition besides `claimant`, or may be released or
    /// forgotten for `claimant`, by the tables this node sees.
    pub(in crate::runtime) fn copy_disposition_for_claimant(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        claimant: Unit,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> HeldCopyDisposition {
        let mut others = transition.partitions_for(key);
        others.retain(|unit| *unit != transition.unit);
        let word_of = |unit: Unit| PartitionWord {
            unit,
            word: self.table_word(domain, transition, unit, key),
        };
        let other_words: Vec<PartitionWord> = others.into_iter().map(word_of).collect();
        copy.disposition_for_claimant(
            EpochLifetimes::of(transition.epoch),
            word_of(transition.unit),
            claimant,
            &other_words,
        )
    }

    /// Whether `used`, a branch of `key` that a table named once, still goes on in its partition, as
    /// this node sees that partition's table.
    pub(in crate::runtime) fn goes_on(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        used: UsedBranch,
    ) -> bool {
        self.table_word(domain, transition, used.unit, key) == TableWord::Placed(used.incarnation)
    }

    /// Whether a living branch of `key` goes on in any partition whose table this node knows. State
    /// that a unit holds of a key no partition uses — or whose branch is already draining for
    /// expiry — expires where it lies.
    pub(in crate::runtime) fn key_goes_on(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> bool {
        transition.partitions_for(key).into_iter().any(|unit| {
            let word = self.table_word(domain, transition, unit, key);
            matches!(word, TableWord::Placed(_)) && self.is_living_in(domain, transition, unit, key)
        })
    }

    /// The partition that goes on with a living branch for the copy the unit of `transition` holds
    /// as `copy`, its own included, or nothing while no table this node knows tells of one. A
    /// branch that drains for expiry takes no record any more, so its holder does not offer it.
    pub(in crate::runtime) fn partition_using(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> Option<KeyInUse> {
        let unit = match self.copy_home(domain, transition, key, copy) {
            CopyHome::Here => transition.unit,
            CopyHome::Elsewhere(used) => used.unit,
            CopyHome::Unread(_) | CopyHome::Unplaced => return None,
        };
        if !self.is_living_in(domain, transition, unit, key) {
            return None;
        }
        self.key_in_use(domain, transition, unit, key)
    }

    /// Reads from their owners the tables this node has yet to see, until they tell where the `copy`
    /// of `key`'s state that the unit of `transition` holds belongs. Returns whether every owner it
    /// asked answered.
    pub(in crate::runtime) async fn read_unread_tables(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> bool {
        let mut answered = true;
        let mut others = transition.partitions_for(key);
        others.retain(|unit| *unit != transition.unit);
        for unit in std::iter::once(transition.unit).chain(others) {
            nervix_primitives::task::consume_budget().await;
            let CopyHome::Unread(_) = self.copy_home(domain, transition, key, copy) else {
                break;
            };
            if self.table_word(domain, transition, unit, key) != TableWord::Unread {
                continue;
            }
            if let Err(error) = self.read_table(domain, transition, unit).await {
                answered = false;
                debug!(
                    domain = domain.as_str(),
                    parametrizer = transition.parametrizer.as_str(),
                    ?unit,
                    error = %format_args!("{error:#}"),
                    "a partition's branch table could not be read; where a key's state belongs \
                     stays open"
                );
            }
        }
        answered
    }

    /// Whether the `copy` of `key`'s state that `holder` gave out to the unit of `transition` stays
    /// with `holder` after all, because either `holder`'s own partition or another partition
    /// besides `transition.unit` goes on with the copy's branch.
    ///
    /// The holder looks at that before it gives anything out, by the tables its own node sees. One
    /// of those tables can be behind. Unless this unit's own partition names the branch, the owner
    /// of `holder`'s partition — and, if `holder` did not keep it, the owners of the remaining
    /// partitions — are therefore asked for the tables they have now. When a table cannot be read,
    /// the error names the partition whose table failed.
    pub(in crate::runtime) async fn copy_stays_with(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        holder: Unit,
        key: &BranchKey,
        copy: HeldCopy,
    ) -> Result<bool, (Unit, Report<BranchOwnershipError>)> {
        if !transition.needs_key_lookup() {
            return Ok(false);
        }
        let begun_now = EpochLifetimes::of(transition.epoch);
        let mut own = self.table_word(domain, transition, transition.unit, key);
        if own == TableWord::Unread {
            self.read_table(domain, transition, transition.unit)
                .await
                .map_err(|error| (transition.unit, error))?;
            own = self.table_word(domain, transition, transition.unit, key);
        }
        if copy.went_on_as(own, begun_now) {
            return Ok(false);
        }
        self.read_table(domain, transition, holder)
            .await
            .map_err(|error| (holder, error))?;
        let holder_word = self.table_word(domain, transition, holder, key);
        let sought = match (copy, holder_word) {
            // Another owner took the partition over while its former one answered.
            (_, TableWord::Unread) => {
                return Err((holder, Report::new(BranchOwnershipError::Unavailable)));
            }
            (_, TableWord::Placed(lifetime)) if copy.is_of(lifetime, begun_now) => {
                return Ok(true);
            }
            // The holder's own partition still keeps the pending branch from before the change.
            (HeldCopy::Reached | HeldCopy::Former, TableWord::Pending(_)) => {
                return Ok(false);
            }
            (HeldCopy::Branch(held), _) => SoughtBranch::Lifetime(held),
            (HeldCopy::Reached | HeldCopy::Former, TableWord::GivenAway(lifetime)) => {
                SoughtBranch::Lifetime(lifetime)
            }
            (HeldCopy::Reached | HeldCopy::Former, TableWord::Placed(_) | TableWord::Nothing) => {
                SoughtBranch::BeforeChange
            }
        };
        for other in transition.partitions_for(key) {
            nervix_primitives::task::consume_budget().await;
            if other == transition.unit || other == holder {
                continue;
            }
            if sought.matches(self.table_word(domain, transition, other, key), begun_now) {
                return Ok(true);
            }
            self.read_table(domain, transition, other)
                .await
                .map_err(|error| (other, error))?;
            match self.table_word(domain, transition, other, key) {
                TableWord::Unread => {
                    return Err((other, Report::new(BranchOwnershipError::Unavailable)));
                }
                word if sought.matches(word, begun_now) => return Ok(true),
                _ => {}
            }
        }
        Ok(false)
    }

    /// Whether another partition besides `transition.unit` is known to go on with a branch of
    /// `key` from before the change.
    ///
    /// Lookup ranking uses this before recording lower-epoch copies as outdated copies to forget:
    /// after two topic growths, a lower-epoch copy may still belong to another partition's ongoing
    /// branch even when a different partition holds a newer-epoch copy.
    pub(in crate::runtime) async fn another_partition_holds_former_branch(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> bool {
        if !transition.needs_key_lookup() {
            return false;
        }
        let begun_now = EpochLifetimes::of(transition.epoch);
        for other in transition.partitions_for(key) {
            nervix_primitives::task::consume_budget().await;
            if other == transition.unit {
                continue;
            }
            if SoughtBranch::BeforeChange
                .matches(self.table_word(domain, transition, other, key), begun_now)
            {
                return true;
            }
            if self.read_table(domain, transition, other).await.is_ok()
                && SoughtBranch::BeforeChange
                    .matches(self.table_word(domain, transition, other, key), begun_now)
            {
                return true;
            }
        }
        false
    }

    /// Reads the table of the partition `unit` from its owner.
    async fn read_table(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let service = self.branch_partition_service(&transition.partition_of(domain, unit))?;
        self.refresh_partition_view(&service).await
    }

    /// Whether the table of the partition `unit` cannot be read any more before this node ends,
    /// because the owner of the partition is lost.
    pub(in crate::runtime) fn table_is_lost(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
    ) -> bool {
        match self.branch_partition_owner(&transition.partition_of(domain, unit)) {
            Ok(owner) => self.owner_is_lost(&owner),
            // The partition is not installed here, so its next owner is not known yet.
            Err(_) => false,
        }
    }

    /// `key` as the table of the partition `unit` names it, while that partition has it.
    pub(in crate::runtime) fn key_in_use(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
        key: &BranchKey,
    ) -> Option<KeyInUse> {
        let service = self
            .branch_partition_service(&transition.partition_of(domain, unit))
            .ok()?;
        let view = service.view.load();
        let (stored, entry) = (view.listed_key(key)?, view.entry(key)?);
        Some(KeyInUse {
            unit,
            key: stored.clone(),
            incarnation: entry.incarnation,
        })
    }

    /// Whether the table of the partition `unit` names a living branch for `key` (neither released
    /// to another partition nor draining for expiry).
    fn is_living_in(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
        key: &BranchKey,
    ) -> bool {
        let Ok(service) = self.branch_partition_service(&transition.partition_of(domain, unit))
        else {
            return false;
        };
        service
            .view
            .load()
            .entry(key)
            .is_some_and(|entry| entry.is_living())
    }

    /// Whether the materialized row described by `candidate` provably belongs to a different branch
    /// than the reading record's branch, according to the published partition tables this node
    /// sees.
    ///
    /// - When `reader_unit`'s own partition began a fresh branch in `reader_epoch`, only a row in
    ///   `reader_unit` written in `reader_epoch` belongs to that branch.
    /// - When `candidate_unit != reader_unit` and `reader_unit`'s partition has a placed branch in
    ///   `reader_epoch`, a row in `candidate_unit` written in `reader_epoch` belongs to
    ///   `candidate_unit`, never to `reader_unit`.
    /// - When `candidate_unit != reader_unit` and `candidate_unit`'s partition began a fresh branch
    ///   in `reader_epoch`, a row in `candidate_unit` written in `reader_epoch` belongs only to
    ///   `candidate_unit`, never to `reader_unit`.
    /// - When both `reader_unit` and `candidate_unit` (`candidate_unit != reader_unit`) have placed
    ///   branches in `reader_epoch`, those are distinct branches, so a row in `candidate_unit`
    ///   belongs to `candidate_unit` rather than `reader_unit`.
    pub(in crate::runtime) fn row_belongs_to_another_branch(
        &self,
        candidate: MaterializedRowCandidate<'_>,
    ) -> bool {
        let MaterializedRowCandidate {
            domain,
            parametrizer,
            reader_unit,
            reader_epoch,
            key,
            candidate_unit,
            candidate_origin,
        } = candidate;
        let begun_now = EpochLifetimes::of(reader_epoch);
        let reader_word =
            self.inherited_table_word(domain, parametrizer, reader_unit, reader_epoch, key);
        if let TableWord::Placed(reader_inc) = reader_word
            && begun_now.include(reader_inc)
        {
            return candidate_unit != reader_unit
                || candidate_origin.map(|origin| origin.epoch) != Some(reader_epoch);
        }
        if candidate_unit == reader_unit {
            return false;
        }
        if matches!(reader_word, TableWord::Placed(_))
            && candidate_origin.map(|origin| origin.epoch) == Some(reader_epoch)
        {
            return true;
        }
        let candidate_word =
            self.inherited_table_word(domain, parametrizer, candidate_unit, reader_epoch, key);
        match candidate_word {
            TableWord::Placed(candidate_inc)
                if begun_now.include(candidate_inc)
                    && candidate_origin.map(|origin| origin.epoch) == Some(reader_epoch) =>
            {
                true
            }
            TableWord::Placed(_) if matches!(reader_word, TableWord::Placed(_)) => true,
            _ => false,
        }
    }

    /// What the table of the inherited partition `unit` says about `key` in `epoch`.
    fn inherited_table_word(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        unit: Unit,
        epoch: PartitionEpochNumber,
        key: &BranchKey,
    ) -> TableWord {
        let subject = BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: parametrizer.clone(),
            unit,
            epoch,
        };
        let Ok(service) = self.branch_partition_service(&subject) else {
            return TableWord::Unread;
        };
        let view = service.view.load();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
            return TableWord::Unread;
        }
        let (Some(stored), Some(entry)) = (view.listed_key(key), view.entry(key)) else {
            return TableWord::Nothing;
        };
        if entry.is_released() {
            return TableWord::GivenAway(entry.incarnation);
        }
        let placed = stored
            .inherited_origin()
            .is_some_and(|origin| origin.epoch == epoch);
        if placed {
            TableWord::Placed(entry.incarnation)
        } else {
            TableWord::Pending(entry.incarnation)
        }
    }

    /// What the table of the partition `unit` says about `key` in the epoch of `transition`.
    fn table_word(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
        key: &BranchKey,
    ) -> TableWord {
        let Ok(service) = self.branch_partition_service(&transition.partition_of(domain, unit))
        else {
            return TableWord::Unread;
        };
        let view = service.view.load();
        if view.owner.as_ref() != Some(&service.scheduled_owner) {
            return TableWord::Unread;
        }
        let (Some(stored), Some(entry)) = (view.listed_key(key), view.entry(key)) else {
            return TableWord::Nothing;
        };
        if entry.is_released() {
            return TableWord::GivenAway(entry.incarnation);
        }
        // Under an inherited count the key keeps the origin it was last seen with, and only an
        // origin of the current epoch says where it belongs now. A direct count says it itself.
        let placed = match stored.inherited_origin() {
            Some(origin) => origin.epoch == transition.epoch,
            None => transition.current.unit_of(&Some(key.clone())).ok() == Some(unit),
        };
        if placed {
            TableWord::Placed(entry.incarnation)
        } else {
            TableWord::Pending(entry.incarnation)
        }
    }

    /// Whether this unit's own partition table still holds `key` at `incarnation` without releasing
    /// it (`Placed` or `Pending`). Returns `None` while the own partition's table is unread.
    pub(in crate::runtime) fn own_partition_holds_branch(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<bool> {
        match self.table_word(domain, transition, transition.unit, key) {
            TableWord::Unread => None,
            TableWord::Placed(held) | TableWord::Pending(held) => Some(held == incarnation),
            TableWord::GivenAway(_) | TableWord::Nothing => Some(false),
        }
    }

    /// Whether this unit's own partition is currently giving away `key` at `incarnation`
    /// (published as `Release`) while the claimant partition has not yet finished claiming and
    /// having it forgotten.
    pub(in crate::runtime) fn own_partition_is_giving_away(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        incarnation: u64,
    ) -> bool {
        self.table_word(domain, transition, transition.unit, key)
            == TableWord::GivenAway(incarnation)
    }

    /// Whether this runtime has an interconnect dispatcher for remote peers (false in single-node
    /// or in-process tests where every partition's branch table lives locally).
    pub(in crate::runtime) fn has_remote_dispatcher(&self) -> bool {
        self.inner.remote_dispatcher.load_full().is_some()
    }

    /// Refreshes this unit's own partition branch table from its owner (read-only, never reporting
    /// activity) before firing a due timer during a partition transition.
    pub(in crate::runtime) async fn refresh_own_partition_table(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let service =
            self.branch_partition_service(&transition.partition_of(domain, transition.unit))?;
        if self.inner.remote_dispatcher.load_full().is_none() {
            return Ok(());
        }
        self.refresh_partition_view(&service).await
    }

    /// Refreshes every other partition's branch table in `transition` from its owner so a stale
    /// cached view on a follower node cannot hide a recently placed moved branch.
    pub(in crate::runtime) async fn refresh_other_tables(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) {
        let mut others = transition.partitions_for(key);
        others.retain(|unit| *unit != transition.unit);
        for unit in others {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = self.read_table(domain, transition, unit).await {
                debug!(
                    domain = domain.as_str(),
                    parametrizer = transition.parametrizer.as_str(),
                    ?unit,
                    error = %format_args!("{error:#}"),
                    "a peer partition's branch table could not be refreshed"
                );
            }
        }
    }

    /// Resolves a moved pre-transition branch for an in-flight batch that left a former partition
    /// right before its key moved to another partition. Returns the moved branch's current
    /// [`KeyInUse`] (carrying the new partition's origin and incarnation) when another partition
    /// of `transition` holds a pre-transition incarnation of `key`.
    pub(in crate::runtime) async fn moved_branch_for_former_origin(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> Option<KeyInUse> {
        let begun_now = EpochLifetimes::of(transition.epoch);
        if let Some(found) = self.find_placed_former_branch(domain, transition, key, begun_now) {
            return Some(found);
        }
        self.refresh_other_tables(domain, transition, key).await;
        self.find_placed_former_branch(domain, transition, key, begun_now)
    }

    fn find_placed_former_branch(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        begun_now: EpochLifetimes,
    ) -> Option<KeyInUse> {
        let mut others = transition.partitions_for(key);
        others.retain(|unit| *unit != transition.unit);
        let mut found = None;
        for unit in others {
            if let TableWord::Placed(incarnation) = self.table_word(domain, transition, unit, key)
                && !begun_now.include(incarnation)
            {
                if found.is_some() {
                    return None;
                }
                let in_use = self.key_in_use(domain, transition, unit, key)?;
                found = Some(in_use);
            }
        }
        found
    }
}

impl UnitPartitionTransition {
    /// The partitions of the current count that can go on with a branch of `key`. A direct count
    /// places the key in one of them. Under an inherited count only a record shows which it is.
    fn partitions_for(&self, key: &BranchKey) -> Vec<Unit> {
        if self.current.is_inherited() {
            return self.current.units();
        }
        match self.current.unit_of(&Some(key.clone())) {
            Ok(unit) => vec![unit],
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// The partition whose unit holds the copy.
    const OWN: Unit = Unit::partition(1);

    /// The other partitions of the current count, in the order they are asked.
    const OTHERS: [Unit; 2] = [Unit::partition(4), Unit::partition(5)];

    /// Two lifetimes from before the change.
    const FORMER: [u64; 2] = [3, 8];

    fn begun_now() -> EpochLifetimes {
        EpochLifetimes::of(PartitionEpochNumber::FIRST.next())
    }

    /// A lifetime that began during the change.
    fn renewed() -> u64 {
        begun_now().first() + 2
    }

    /// Everything one table can say about the key with one of the three lifetimes.
    fn words() -> Vec<TableWord> {
        let mut words = vec![TableWord::Unread, TableWord::Nothing];
        for lifetime in [FORMER[0], FORMER[1], renewed()] {
            words.push(TableWord::Placed(lifetime));
            words.push(TableWord::Pending(lifetime));
            words.push(TableWord::GivenAway(lifetime));
        }
        words
    }

    fn home(copy: HeldCopy, own: TableWord, others: [TableWord; 2]) -> CopyHome {
        copy.home(
            begun_now(),
            PartitionWord {
                unit: OWN,
                word: own,
            },
            OTHERS
                .into_iter()
                .zip(others)
                .map(|(unit, word)| PartitionWord { unit, word }),
        )
    }

    /// The branches the other partitions' tables go on with, where `is_sought` accepts the lifetime.
    fn used_where(others: [TableWord; 2], is_sought: impl Fn(u64) -> bool) -> Vec<UsedBranch> {
        let mut used = Vec::new();
        for (unit, word) in OTHERS.into_iter().zip(others) {
            if let TableWord::Placed(incarnation) = word
                && is_sought(incarnation)
            {
                used.push(UsedBranch { unit, incarnation });
            }
        }
        used
    }

    fn first_unread(others: [TableWord; 2]) -> Option<CopyHome> {
        let position = others.iter().position(|word| *word == TableWord::Unread)?;
        Some(CopyHome::Unread(OTHERS[position]))
    }

    /// Every combination of what the holder's own table and the two others can say.
    fn combinations() -> Vec<(TableWord, [TableWord; 2])> {
        let mut combinations = Vec::new();
        for own in words() {
            for first in words() {
                for second in words() {
                    combinations.push((own, [first, second]));
                }
            }
        }
        combinations
    }

    /// The branch's lifetime decides alone: the partition whose table goes on with that very
    /// lifetime has it, the holder's own or another one, and nothing is settled while a table that
    /// may name it is unread.
    #[test]
    fn a_branch_belongs_to_the_partition_whose_table_goes_on_with_its_lifetime() {
        for held in [FORMER[0], FORMER[1], renewed()] {
            for (own, others) in combinations() {
                let used = used_where(others, |lifetime| lifetime == held);
                let expected = if own == TableWord::Placed(held) {
                    CopyHome::Here
                } else if let Some(used) = used.first() {
                    CopyHome::Elsewhere(*used)
                } else if own == TableWord::Unread {
                    CopyHome::Unread(OWN)
                } else if let Some(unread) = first_unread(others) {
                    unread
                } else {
                    CopyHome::Unplaced
                };
                assert_eq!(
                    home(HeldCopy::Branch(held), own, others),
                    expected,
                    "lifetime {held}, own table {own:?}, others {others:?}"
                );
            }
        }
    }

    /// A row names no lifetime, so its holder's table tells first whether the branch from before the
    /// change is still there. Only when it is not, or was begun anew, does the row belong to the one
    /// other partition that goes on with a branch from before the change.
    #[test]
    fn a_row_from_before_the_change_belongs_to_the_partition_that_goes_on_with_its_branch() {
        for (own, others) in combinations() {
            let expected = match own {
                TableWord::Placed(lifetime) if lifetime != renewed() => CopyHome::Here,
                _ => home_of_a_row_not_kept(own, others),
            };
            assert_eq!(
                home(HeldCopy::Former, own, others),
                expected,
                "own table {own:?}, others {others:?}"
            );
        }
    }

    /// A row that a record of the current epoch wrote is of whatever branch goes on in its holder's
    /// partition, one that began during the change included. Once that partition gave the branch
    /// away, the row belongs where any other one of it would.
    #[test]
    fn a_row_written_since_the_change_stays_with_the_branch_that_goes_on_there() {
        for (own, others) in combinations() {
            let expected = match own {
                TableWord::Placed(_) => CopyHome::Here,
                _ => home_of_a_row_not_kept(own, others),
            };
            assert_eq!(
                home(HeldCopy::Reached, own, others),
                expected,
                "own table {own:?}, others {others:?}"
            );
        }
    }

    /// What a claimant took from a holder is its own once its partition names the branch. Only the
    /// holder's partition can say that about a row which a record of this epoch reached there.
    #[test]
    fn a_partition_goes_on_with_a_copy_only_as_far_as_the_copy_tells_its_branch() {
        for word in words() {
            for held in [FORMER[0], FORMER[1], renewed()] {
                assert_eq!(
                    HeldCopy::Branch(held).went_on_as(word, begun_now()),
                    word == TableWord::Placed(held),
                    "lifetime {held}, table {word:?}"
                );
            }
            let former = [TableWord::Placed(FORMER[0]), TableWord::Placed(FORMER[1])];
            assert_eq!(
                HeldCopy::Former.went_on_as(word, begun_now()),
                former.contains(&word),
                "table {word:?}"
            );
            assert!(
                !HeldCopy::Reached.went_on_as(word, begun_now()),
                "table {word:?}"
            );
        }
    }

    /// Where a row belongs whose branch does not go on in its holder's partition.
    fn home_of_a_row_not_kept(own: TableWord, others: [TableWord; 2]) -> CopyHome {
        match own {
            TableWord::Unread => CopyHome::Unread(OWN),
            TableWord::Pending(_) => CopyHome::Unplaced,
            TableWord::GivenAway(lifetime) => {
                let used = used_where(others, |used| used == lifetime);
                match (used.first(), first_unread(others)) {
                    (Some(used), _) => CopyHome::Elsewhere(*used),
                    (None, Some(unread)) => unread,
                    (None, None) => CopyHome::Unplaced,
                }
            }
            TableWord::Placed(_) | TableWord::Nothing => {
                let former = used_where(others, |lifetime| lifetime != renewed());
                match (former.as_slice(), first_unread(others)) {
                    ([_, _], _) => CopyHome::Unplaced,
                    (_, Some(unread)) => unread,
                    ([used], None) => CopyHome::Elsewhere(*used),
                    (_, None) => CopyHome::Unplaced,
                }
            }
        }
    }

    #[nervix_primitives::test]
    async fn own_partition_holds_and_moved_branch_for_former_origin_track_takeover() {
        let runtime = Runtime::default();
        let domain = DomainName::parse("default").expect("valid domain");
        let parametrizer = ParametrizerName::parse("by_tenant").expect("valid parametrizer");
        let owner = ClusterNodeName::parse("node-1").expect("valid owner");
        let epoch1 = PartitionEpochNumber::FIRST;
        let epoch2 = epoch1.next();
        let inherited = |count| {
            RelayPartitioning::of_partitions(
                nervix_models::ResolvedParametrizerPartitions::Inherited(
                    std::num::NonZeroU16::new(count).expect("positive partition count"),
                ),
            )
        };
        let transition = UnitPartitionTransition {
            parametrizer: parametrizer.clone(),
            epoch: epoch2,
            current: inherited(2),
            previous: inherited(1),
            holding: Default::default(),
            unit: Unit::partition(0),
        };
        let key_old = crate::runtime::test_fixtures::inherited_tenant_key("alpha", 0, epoch1);
        let key_new = crate::runtime::test_fixtures::inherited_tenant_key("alpha", 1, epoch2);

        let own = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &parametrizer,
            Unit::partition(0),
            epoch2,
            owner.clone(),
        );
        let peer = runtime.install_test_branch_partition_of_epoch(
            &domain,
            &parametrizer,
            Unit::partition(1),
            epoch2,
            owner,
        );
        own.replace(1, Some((key_old.clone(), 5)));
        peer.replace(1, None);

        assert_eq!(
            runtime.own_partition_holds_branch(&domain, &transition, &key_old, 5),
            Some(true)
        );
        assert!(!runtime.own_partition_is_giving_away(&domain, &transition, &key_old, 5));

        own.publish(2, [(key_old.clone(), 5, BranchDecisionKind::Release)]);
        assert_eq!(
            runtime.own_partition_holds_branch(&domain, &transition, &key_old, 5),
            Some(false)
        );
        assert!(runtime.own_partition_is_giving_away(&domain, &transition, &key_old, 5));

        peer.replace(2, Some((key_new.clone(), 5)));
        own.publish(3, [(key_old.clone(), 5, BranchDecisionKind::Remove)]);
        assert!(!runtime.own_partition_is_giving_away(&domain, &transition, &key_old, 5));

        let in_use = runtime
            .moved_branch_for_former_origin(&domain, &transition, &key_old)
            .await
            .expect("moved pre-transition incarnation must resolve in peer partition");
        assert_eq!(
            in_use.key.inherited_origin().map(|o| o.unit),
            Some(Unit::partition(1))
        );
        assert_eq!(in_use.key.inherited_origin().map(|o| o.epoch), Some(epoch2));
        assert_eq!(in_use.incarnation, 5);
    }

    fn disposition(
        copy: HeldCopy,
        own: TableWord,
        claimant: Unit,
        others: [TableWord; 2],
    ) -> HeldCopyDisposition {
        let other_words: Vec<PartitionWord> = OTHERS
            .into_iter()
            .zip(others)
            .map(|(unit, word)| PartitionWord { unit, word })
            .collect();
        copy.disposition_for_claimant(
            begun_now(),
            PartitionWord {
                unit: OWN,
                word: own,
            },
            claimant,
            &other_words,
        )
    }

    /// A holder keeps a branch for its own partition (`KeptHere`), keeps it for another partition
    /// besides the claimant (`KeptForAnother`) without confirming it locally, and releases or
    /// forgets it only for the claimant whose partition goes on with the branch or when no other
    /// partition claims it.
    #[test]
    fn a_holder_keeps_a_branch_that_belongs_to_another_partition_than_the_claimant() {
        for held in [FORMER[0], FORMER[1], renewed()] {
            for claimant in OTHERS {
                for (own, others) in combinations() {
                    let expected = match home(HeldCopy::Branch(held), own, others) {
                        CopyHome::Here => HeldCopyDisposition::KeptHere,
                        CopyHome::Elsewhere(used) if used.unit != claimant => {
                            HeldCopyDisposition::KeptForAnother
                        }
                        CopyHome::Elsewhere(_) | CopyHome::Unread(_) | CopyHome::Unplaced => {
                            HeldCopyDisposition::ForClaimant
                        }
                    };
                    assert_eq!(
                        disposition(HeldCopy::Branch(held), own, claimant, others),
                        expected,
                        "lifetime {held}, claimant {claimant:?}, own {own:?}, others {others:?}"
                    );
                }
            }
        }
    }

    /// A holder keeps a former row for another partition whenever that partition (and not the
    /// claimant) goes on with a branch from before the change, including when two other partitions
    /// hold former branches or a third table is still unread.
    #[test]
    fn a_holder_keeps_a_former_row_that_belongs_to_another_partition_than_the_claimant() {
        for claimant in OTHERS {
            let other_unit = if claimant == OTHERS[0] {
                OTHERS[1]
            } else {
                OTHERS[0]
            };
            for (own, others) in combinations() {
                let expected = match home(HeldCopy::Former, own, others) {
                    CopyHome::Here => HeldCopyDisposition::KeptHere,
                    CopyHome::Elsewhere(used) if used.unit != claimant => {
                        HeldCopyDisposition::KeptForAnother
                    }
                    CopyHome::Elsewhere(_) => HeldCopyDisposition::ForClaimant,
                    CopyHome::Unread(_) | CopyHome::Unplaced => {
                        if matches!(own, TableWord::GivenAway(_)) {
                            HeldCopyDisposition::ForClaimant
                        } else {
                            let former = used_where(others, |lifetime| lifetime != renewed());
                            let claimant_goes_on = former.iter().any(|used| used.unit == claimant);
                            let another_goes_on = former.iter().any(|used| used.unit == other_unit);
                            if !claimant_goes_on && another_goes_on {
                                HeldCopyDisposition::KeptForAnother
                            } else {
                                HeldCopyDisposition::ForClaimant
                            }
                        }
                    }
                };
                assert_eq!(
                    disposition(HeldCopy::Former, own, claimant, others),
                    expected,
                    "claimant {claimant:?}, own {own:?}, others {others:?}"
                );
            }
        }
    }
}
