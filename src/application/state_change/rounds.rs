//! The order in which the units of one graph node carry out a statement's change.
//!
//! Layer: decisions.
//! - **Owns.** Which units run next and over which branch keys each of them runs; what a unit is
//!   told of the keys that other units held before and of the branch tables it had confirmed in an
//!   earlier step; and which units are done with the statement.
//! - **Depends on.** The units the statement selected, and the partition counts that place a branch
//!   key by its fingerprint.
//! - **Must not know.** How a unit is reached, how it changes a branch, what it counts, or why a
//!   statement ends early.
//!
//! While no branch key moves there is one step: every unit runs over all its branches at once.
//!
//! While a partition transition lasts, a key's state may move from the unit that holds it to the
//! unit the current partition count places the key in, at most once and never back. The keys are
//! therefore gone through in ranges of their key order, and each range in the order the state
//! moves: first the units that hold keys outside their partition say what they did with them, and
//! then the units the keys belong in change what is not changed yet. Wherever a state lies when
//! its key's turn comes, it is changed once.
//!
//! Keys that inherit their partition go through the same two steps with every unit in both, since
//! only a record tells a unit which of its keys belong there. Two units can have a state of their
//! own for such a key, and each changes its own.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
};

use nervix_interconnect::state_change::{
    ConfirmedBranchTables, HolderVisit, StateChangeScope, VisitedKey,
};
use nervix_models::{BranchKeyPosition, ResolvedParametrizerPartitions, Unit};

use super::target::{MovingKeys, TargetUnits};

/// What one unit does in a step.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct UnitRun {
    pub(super) unit: Unit,
    pub(super) scope: StateChangeScope,
}

/// The steps of one statement. The runs of a step may go on at once, and each step begins when the
/// one before it is over.
pub(super) struct ChangeRounds {
    /// The statement is done with the keys up to here.
    position: Reach,
    /// The units the current partition count places keys in, until each is done with its last keys.
    /// Each with the branch tables that the statement had confirmed there last.
    homes: BTreeMap<Unit, Option<ConfirmedBranchTables>>,
    /// The units that may hold keys outside their partition.
    holders: BTreeMap<Unit, Holder>,
    /// The partition count that tells a key's own unit from its fingerprint. Nothing when only a
    /// record tells it, because the key inherited its partition from an external one.
    placed_by: Option<ResolvedParametrizerPartitions>,
    /// Up to this many visits of holding units go into one step.
    most_visits: usize,
    /// Up to this many archived bytes of visits go into one step.
    most_visit_bytes: usize,
    /// Whether the last step asked the units that hold keys outside their partition.
    visiting: bool,
}

/// How far something went through the branch keys, in key order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Reach {
    Start,
    Key(BranchKeyPosition),
    End,
}

/// A unit that may hold keys outside their partition.
struct Holder {
    /// How far the unit went through the keys it holds outside their partition.
    reached: Reach,
    /// What it did with those of them the statement is not done with. Nothing before its first
    /// answer.
    visit: Option<HolderVisit>,
}

impl ChangeRounds {
    /// The steps over `units`, in each of which a unit is told of at most `most_visits` visits
    /// within `most_visit_bytes` archived bytes, unless more units than that held one key.
    pub(super) fn over(units: &TargetUnits, most_visits: usize, most_visit_bytes: usize) -> Self {
        let mut holders = BTreeMap::new();
        let mut placed_by = None;
        if let Some(MovingKeys {
            holders: holding,
            placed_by: partitions,
        }) = &units.moving
        {
            placed_by = *partitions;
            for unit in holding {
                holders.insert(
                    *unit,
                    Holder {
                        reached: Reach::Start,
                        visit: None,
                    },
                );
            }
        }
        Self {
            position: Reach::Start,
            homes: units.homes.iter().map(|unit| (*unit, None)).collect(),
            holders,
            placed_by,
            most_visits,
            most_visit_bytes,
            visiting: false,
        }
    }

    /// The runs of the next step, or nothing once every unit is done.
    pub(super) fn next_step(&mut self) -> Option<Vec<UnitRun>> {
        loop {
            let after = match &self.position {
                Reach::Start => None,
                Reach::Key(position) => Some(position.clone()),
                Reach::End => return None,
            };
            let mut runs = Vec::new();
            for (unit, holder) in &self.holders {
                if holder.reached <= self.position {
                    runs.push(UnitRun {
                        unit: *unit,
                        scope: StateChangeScope::Misplaced {
                            after: after.clone(),
                        },
                    });
                }
            }
            self.visiting = !runs.is_empty();
            if self.visiting {
                return Some(runs);
            }
            let through = self.range_end();
            self.position = match &through {
                Some(position) => Reach::Key(position.clone()),
                None => Reach::End,
            };
            let mut visits = self.take_visits(through.as_ref());
            for (unit, confirmed) in &self.homes {
                runs.push(UnitRun {
                    unit: *unit,
                    scope: StateChangeScope::Placed {
                        after: after.clone(),
                        through: through.clone(),
                        visits: visits.remove(unit).unwrap_or_default(),
                        confirmed: *confirmed,
                    },
                });
            }
            // No unit is left for the range once each of them refused the change.
            if !runs.is_empty() {
                return Some(runs);
            }
        }
    }

    /// `unit` visited the keys it holds outside their partition up to `through`, or its last ones
    /// when nothing follows.
    pub(super) fn visited(
        &mut self,
        unit: Unit,
        visit: HolderVisit,
        through: Option<BranchKeyPosition>,
    ) {
        let Some(holder) = self.holders.get_mut(&unit) else {
            return;
        };
        holder.reached = match through {
            Some(position) => Reach::Key(position),
            None => Reach::End,
        };
        // The unit is asked again only when the statement is done with every key of the visit
        // before.
        holder.visit = Some(visit);
    }

    /// `unit` had the branch tables `confirmed` confirmed for the statement, so its later runs need
    /// not ask their owners again.
    pub(super) fn confirmed(&mut self, unit: Unit, confirmed: ConfirmedBranchTables) {
        if let Some(home) = self.homes.get_mut(&unit) {
            *home = Some(confirmed);
        }
    }

    /// `unit` did all it had to do in the last step.
    pub(super) fn finished(&mut self, unit: Unit) {
        if self.visiting {
            self.holds_no_more(unit);
        } else if self.position == Reach::End {
            self.homes.remove(&unit);
        }
    }

    /// `unit` cannot carry the change out and takes no further part. What it did before counts.
    pub(super) fn refused(&mut self, unit: Unit) {
        self.holds_no_more(unit);
        self.homes.remove(&unit);
    }

    /// Whether the statement has nothing left to do in `unit`.
    pub(super) fn is_done_in(&self, unit: Unit) -> bool {
        let holds_none = match self.holders.get(&unit) {
            Some(holder) => holder.reached == Reach::End,
            None => true,
        };
        holds_none && !self.homes.contains_key(&unit)
    }

    fn holds_no_more(&mut self, unit: Unit) {
        if let Some(holder) = self.holders.get_mut(&unit) {
            holder.reached = Reach::End;
        }
    }

    /// The last key of the next range, or nothing when it holds all that follow. Every holding unit
    /// went through the whole range, and what they did with its keys fits into one step.
    fn range_end(&self) -> Option<BranchKeyPosition> {
        let mut covered: Option<&BranchKeyPosition> = None;
        let mut nearest = BinaryHeap::new();
        for holder in self.holders.values() {
            if let Reach::Key(reached) = &holder.reached {
                covered = Some(match covered {
                    Some(covered) => reached.min(covered),
                    None => reached,
                });
            }
            if let Some(visit) = &holder.visit {
                nearest.extend(NearestVisit::of(&visit.keys).map(Reverse));
            }
        }
        // The last key the walk came to, and the one before it.
        let mut last: Option<&BranchKeyPosition> = None;
        let mut before_last: Option<&BranchKeyPosition> = None;
        let mut room = self.most_visits;
        let mut bytes_left = self.most_visit_bytes;
        while let Some(Reverse(NearestVisit { key, later })) = nearest.pop() {
            if covered.is_some_and(|covered| &key.position > covered) {
                break;
            }
            if last != Some(&key.position) {
                before_last = last;
                last = Some(&key.position);
            }
            let Some(left) = room.checked_sub(1) else {
                // The visits of one key stay together, so the range ends with the key before. A
                // first key with more visits than fit goes alone.
                return before_last.or(last).cloned();
            };
            let Some(remaining_bytes) = bytes_left.checked_sub(key.budget_bytes()) else {
                return before_last.or(last).cloned();
            };
            room = left;
            bytes_left = remaining_bytes;
            nearest.extend(NearestVisit::of(later).map(Reverse));
        }
        covered.cloned()
    }

    /// Takes the visits of the keys up to `through`, or of all, and gives each unit the ones of the
    /// keys that may be its own.
    fn take_visits(
        &mut self,
        through: Option<&BranchKeyPosition>,
    ) -> BTreeMap<Unit, Vec<HolderVisit>> {
        let mut told = BTreeMap::new();
        for unit in self.homes.keys() {
            told.insert(*unit, Vec::new());
        }
        for holder in self.holders.values_mut() {
            let Some(visit) = holder.take_visit(through) else {
                continue;
            };
            let Some(partitions) = self.placed_by else {
                for visits in told.values_mut() {
                    visits.push(visit.clone());
                }
                continue;
            };
            let mut by_home = BTreeMap::<Unit, Vec<VisitedKey>>::new();
            for key in visit.keys {
                let home = partitions.unit_of(key.fingerprint.partition_seed());
                by_home.entry(home).or_default().push(key);
            }
            for (home, keys) in by_home {
                if let Some(visits) = told.get_mut(&home) {
                    visits.push(HolderVisit {
                        holder: visit.holder,
                        start: visit.start,
                        keys,
                    });
                }
            }
        }
        told
    }
}

impl Holder {
    /// Takes the visits of the keys up to `through`, or of all, out of the unit's last answer.
    fn take_visit(&mut self, through: Option<&BranchKeyPosition>) -> Option<HolderVisit> {
        let visit = self.visit.as_mut()?;
        let taken = match through {
            Some(through) => visit.keys.partition_point(|key| key.position <= *through),
            None => visit.keys.len(),
        };
        let later = visit.keys.split_off(taken);
        let keys = std::mem::replace(&mut visit.keys, later);
        if keys.is_empty() {
            return None;
        }
        Some(HolderVisit {
            holder: visit.holder,
            start: visit.start,
            keys,
        })
    }
}

/// The first of one unit's visits that a range has not taken in yet. Visits sort by their key.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct NearestVisit<'a> {
    key: &'a VisitedKey,
    later: &'a [VisitedKey],
}

impl<'a> NearestVisit<'a> {
    fn of(visits: &'a [VisitedKey]) -> Option<Self> {
        let (key, later) = visits.split_first()?;
        Some(Self { key, later })
    }
}

#[cfg(test)]
#[path = "rounds_tests.rs"]
mod tests;
