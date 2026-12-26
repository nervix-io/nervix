//! Finding where a unit has the state of a page's branches, in the task that keeps the state.
//!
//! Layer: data plane.
//! - **Owns.** The one lookup a unit's task keeps for a statement: the branches of one page, found
//!   one after another as each settles, and answered together; and how the supervisor of a
//!   processor's unit and the state task of a relay's unit answer for their branches.
//! - **Depends on.** The rule by which a change reaches a key once; a processor unit's branch
//!   registry, whether the unit restored its branches, the key whose first branch it is building
//!   and what this node knows of the lists that name its branches; the records a relay's unit
//!   keeps; and the part either takes in a partition transition.
//! - **Must not know.** What the statement does with a branch, or how a page is chosen.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::VecDeque;

use nervix_branches::{BranchLifetime, HolderCopy, KeyHold, KeyStep, StateOrigin};
use nervix_models::{DomainName, Unit};
use nervix_primitives::sync::{Arc, oneshot};
use nervix_recovery::NoReceiver as _;

use super::moves::VisitedKeys;
use crate::runtime::{
    BranchKey, BranchTemplate, MaterializedRelayStateOriginator, Runtime, RuntimeStateKind,
    branch_listing::{ListConfirmation, ListedLifetime, UnitBranchLists},
    materialized_partition_moves::MaterializedPartitionMoves,
    materialized_state::{PublishedMaterializedRow, RecordMove},
    processor_partition_moves::{ProcessorBranchSlot, ProcessorBranches, ProcessorPartitionMoves},
};

/// The task that keeps a unit's state, as a lookup reads it between two of the task's events.
pub(in crate::runtime) trait StateKeeper {
    /// One branch's state, as the page goes on with it.
    type State;

    fn unit(&self) -> Unit;

    /// How the unit has `key` now.
    fn hold(&self, key: &Option<BranchKey>) -> KeyHold<Self::State>;

    /// Whether the unit takes part in a partition transition, and so can ask for a key's state.
    fn takes_part(&self) -> bool;

    /// Asks for the state of `key`, which another unit gave away. The key moves from then on,
    /// unless no unit has it.
    fn demand(&mut self, key: &BranchKey);
}

/// Where a unit has the state of one branch of a page.
pub(in crate::runtime) enum StatePlace<S> {
    /// Here, for the page to change.
    Here {
        state: S,
        /// Whether the state is the unit's own, whatever other units have for the branch. The rows
        /// a visit of another unit counted are not these ones then.
        own: bool,
    },
    /// The branch has no state left.
    Absent,
    /// The branch's state was changed in the unit it came from, or another unit answers for it.
    Elsewhere,
}

/// One branch of a page to look up.
struct SoughtBranch {
    key: Option<BranchKey>,
    /// Whether the unit asked for the key's state because of this lookup.
    demanded: bool,
}

/// The branches of one page a statement asks the task of a unit to find.
///
/// The task keeps the lookup beside its other work and goes on with it at every turn of its loop:
/// the task alone changes what the lookup reads, so a branch that was not settled is looked at
/// again after each change. One statement at a time works through a unit's pages, so the unit keeps
/// one lookup, and a further one replaces one whose statement no longer waits.
pub(in crate::runtime) struct PageLookup<S> {
    visited: VisitedKeys,
    /// The branches not found yet, in the page's order.
    sought: VecDeque<SoughtBranch>,
    places: Vec<StatePlace<S>>,
    /// Takes one place for each branch, in the order they were asked for.
    response: oneshot::Sender<Vec<StatePlace<S>>>,
}

impl<S> PageLookup<S> {
    /// The lookup of the branches of `keys`, which are the ones `visited` says of their unit.
    pub(in crate::runtime) fn new(
        visited: VisitedKeys,
        keys: impl IntoIterator<Item = Option<BranchKey>>,
        response: oneshot::Sender<Vec<StatePlace<S>>>,
    ) -> Self {
        let sought = keys
            .into_iter()
            .map(|key| SoughtBranch {
                key,
                demanded: false,
            })
            .collect::<VecDeque<_>>();
        Self {
            visited,
            places: Vec::with_capacity(sought.len()),
            sought,
            response,
        }
    }

    /// Finds the branches that are settled now, going on after those found before, and answers the
    /// statement once it found every one. Returns itself while a branch is not settled, and
    /// nothing once it answered or its statement no longer waits.
    pub(in crate::runtime) fn advance(
        mut self,
        keeper: &mut impl StateKeeper<State = S>,
    ) -> Option<Self> {
        if self.response.is_closed() {
            return None;
        }
        while let Some(sought) = self.sought.front_mut() {
            let Some(place) = self.visited.place(sought, keeper) else {
                return Some(self);
            };
            self.places.push(place);
            self.sought.pop_front();
        }
        self.response
            .send(self.places)
            .means_peer_left("state change that looks for branches");
        None
    }
}

impl VisitedKeys {
    /// Where the unit of `keeper` has the branch `sought`, or nothing while that is not settled.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the keeper is the task that keeps the unit's state, which \
                                   answers from its own state and starts at most one claim for \
                                   each branch a statement looks for")
    )]
    fn place<K: StateKeeper>(
        &self,
        sought: &mut SoughtBranch,
        keeper: &mut K,
    ) -> Option<StatePlace<K::State>> {
        let visits = match self {
            Self::Placed(visits) => visits.of_key(&sought.key),
            Self::Misplaced => {
                let hold = keeper.hold(&sought.key);
                let own = hold.is_own();
                return match hold {
                    KeyHold::Moving => None,
                    KeyHold::Held { state, .. } => Some(StatePlace::Here { state, own }),
                    KeyHold::GivenAway | KeyHold::NotHeld => Some(StatePlace::Elsewhere),
                };
            }
        };
        loop {
            let may_demand = !sought.demanded && keeper.takes_part();
            let hold = keeper.hold(&sought.key);
            let own = hold.is_own();
            match visits.step(keeper.unit(), hold, may_demand) {
                KeyStep::Change(state) => return Some(StatePlace::Here { state, own }),
                KeyStep::LeaveAlone => return Some(StatePlace::Elsewhere),
                KeyStep::Absent => return Some(StatePlace::Absent),
                KeyStep::Wait => return None,
                KeyStep::Demand => {
                    sought.demanded = true;
                    if let Some(key) = &sought.key {
                        keeper.demand(key);
                    }
                }
            }
        }
    }
}

/// A branch of a processor unit that keeps state, as the unit's supervisor has it between two of its
/// events.
pub(in crate::runtime) enum UnitBranch {
    /// A task runs the branch in `slot`, or ran it there and has ended by itself since.
    Running {
        /// Stays live however the unit's registry changes later.
        slot: Arc<ProcessorBranchSlot>,
        lifetime: BranchLifetime,
    },
    /// No task runs the branch, whose last one ended by itself. The keys that one published are
    /// still there, and the branch goes on with them once a record begins its next task.
    Unattended,
}

/// The lookup of branches of a processor unit.
pub(in crate::runtime) type BranchLookup = PageLookup<UnitBranch>;

/// The branches of a processor unit, as its supervisor holds them.
pub(in crate::runtime) struct UnitBranches<'a> {
    pub(in crate::runtime) runtime: &'a Runtime,
    pub(in crate::runtime) domain: &'a DomainName,
    pub(in crate::runtime) template: &'a BranchTemplate,
    pub(in crate::runtime) instances: &'a ProcessorBranches,
    /// Whether the unit has yet to restore its branches, so a branch it lacks may still appear.
    pub(in crate::runtime) restoring: bool,
    /// The key whose first branch the unit is building.
    pub(in crate::runtime) building: Option<&'a Option<BranchKey>>,
    /// Whether the lists this node knows may decide about the branches the unit restored.
    pub(in crate::runtime) confirmation: &'a ListConfirmation,
    /// The unit's part in a partition transition, while it has one.
    pub(in crate::runtime) moves: Option<&'a mut ProcessorPartitionMoves>,
}

impl UnitBranches<'_> {
    /// Whether the branch of `key`, which no task runs, has published state that its next task
    /// would go on with. The state inspection lists that state too.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a statement asks what a branch that no task runs has published",
            key = "one branch of the page the statement looks for",
            bound = "one short lookup each time the unit looks for the branch, whose guard ends \
                     before the published state is read"
        )
    )]
    fn left_state_behind(&self, key: &Option<BranchKey>) -> bool {
        let owner = &self.template.owner;
        let published_incarnation = match owner.node.kind {
            nervix_models::ModelKind::Deduplicator => {
                let Ok(placement) = self.runtime.run_state_placement_for_unit(
                    self.domain,
                    RuntimeStateKind::Deduplicator,
                    owner.node.kind,
                    &owner.node.identifier,
                    owner.unit,
                    key.clone(),
                ) else {
                    return false;
                };
                let Some(published) = self
                    .runtime
                    .inner
                    .replicated_deduplicator_states
                    .get(&placement)
                    .map(|entry| entry.value().clone())
                else {
                    return false;
                };
                let latest = published.generations.load();
                if latest.value.keys.is_empty() {
                    return false;
                }
                latest.value.incarnation
            }
            nervix_models::ModelKind::Inferencer => {
                let Ok(placement) = self.runtime.run_state_placement_for_unit(
                    self.domain,
                    RuntimeStateKind::Inferencer,
                    owner.node.kind,
                    &owner.node.identifier,
                    owner.unit,
                    key.clone(),
                ) else {
                    return false;
                };
                let Some(published) = self
                    .runtime
                    .inner
                    .state_replication_routing
                    .inferencer(&placement)
                else {
                    return false;
                };
                let latest = published.generations.load();
                let Some(carried) = latest.value.as_ref() else {
                    return false;
                };
                Some(carried.incarnation)
            }
            _ => return false,
        };
        let Some(parametrizer) = &self.template.parametrizer else {
            // Unparametrized work has one branch, which nothing removes.
            return true;
        };
        let Some(incarnation) = published_incarnation else {
            return false;
        };
        let lists = UnitBranchLists::new(
            self.runtime,
            self.domain,
            parametrizer,
            self.template.partition_transition.as_ref(),
            self.confirmation,
        );
        match lists.find(key, incarnation) {
            // While this node does not know the list yet, the state may be a branch's.
            ListedLifetime::Named | ListedLifetime::Unknown => true,
            // The partition ended the branch, and with it whatever the branch published.
            ListedLifetime::Unnamed => false,
        }
    }

    /// Where the state of `key` came from, which the unit's present task took over from no other
    /// unit.
    fn unclaimed_origin(&self, key: &Option<BranchKey>) -> StateOrigin {
        match &self.moves {
            Some(moves) if moves.owns(key) => StateOrigin::Own,
            Some(_) | None => StateOrigin::Unknown,
        }
    }
}

impl StateKeeper for UnitBranches<'_> {
    type State = UnitBranch;

    fn unit(&self) -> Unit {
        self.template.owner.unit
    }

    fn hold(&self, key: &Option<BranchKey>) -> KeyHold<Self::State> {
        if self.restoring || self.building == Some(key) {
            return KeyHold::Moving;
        }
        if let (Some(moves), Some(key)) = (&self.moves, key)
            && moves.is_moving(key)
        {
            return KeyHold::Moving;
        }
        let Some(slot) = self.instances.get(key) else {
            if !self.left_state_behind(key) {
                return KeyHold::NotHeld;
            }
            return KeyHold::Held {
                state: UnitBranch::Unattended,
                origin: self.unclaimed_origin(key),
                copy: HolderCopy::Unread,
            };
        };
        let origin = match slot.as_ref() {
            ProcessorBranchSlot::Live(task) => match task.claimed {
                Some(claimed) => StateOrigin::Claimed(claimed),
                None => self.unclaimed_origin(key),
            },
            ProcessorBranchSlot::Changing { .. } => return KeyHold::Moving,
            ProcessorBranchSlot::Released(_) => return KeyHold::GivenAway,
        };
        // Unparametrized work has one branch, which no partition ends, and so no lifetime.
        let incarnation = if key.is_some() {
            self.instances.incarnation_of(key)
        } else {
            None
        };
        KeyHold::Held {
            state: UnitBranch::Running {
                slot,
                lifetime: BranchLifetime::new(incarnation),
            },
            origin,
            // A released branch waits with its unit for the word to forget it, and serves nobody.
            copy: HolderCopy::Unread,
        }
    }

    fn takes_part(&self) -> bool {
        self.moves.is_some()
    }

    fn demand(&mut self, key: &BranchKey) {
        if let Some(moves) = &mut self.moves {
            moves.demand(self.runtime, self.domain, self.template, key);
        }
    }
}

/// The lookup of branches of a materialized relay's unit, whose state is the record each keeps.
pub(in crate::runtime) type RecordLookup = PageLookup<PublishedMaterializedRow>;

/// The records of a materialized relay's unit, as its state task holds them.
pub(in crate::runtime) struct UnitRecords<'a> {
    pub(in crate::runtime) runtime: &'a Runtime,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) state: &'a MaterializedRelayStateOriginator,
    /// The unit's part in a partition transition, while it has one.
    pub(in crate::runtime) moves: Option<&'a mut MaterializedPartitionMoves>,
}

impl StateKeeper for UnitRecords<'_> {
    type State = PublishedMaterializedRow;

    fn unit(&self) -> Unit {
        self.unit
    }

    fn hold(&self, key: &Option<BranchKey>) -> KeyHold<Self::State> {
        // A consumer that finds no record in the key's own unit reads the one another unit keeps
        // until it is told to forget it.
        let mut copy = HolderCopy::Unread;
        let mut origin = StateOrigin::Unknown;
        if let Some(moves) = &self.moves {
            if key.as_ref().is_some_and(|key| moves.is_moving(key)) {
                return KeyHold::Moving;
            }
            if moves.gave_away(self.state, key) {
                return KeyHold::GivenAway;
            }
            copy = HolderCopy::Readable;
            if moves.owns(key) {
                origin = StateOrigin::Own;
            }
        }
        let Some(record) = self.state.read().published_record(key) else {
            return KeyHold::NotHeld;
        };
        match self.state.record_move(key) {
            Some(RecordMove::Claimed {
                origin: claimed,
                forgotten,
            }) => {
                origin = StateOrigin::Claimed(claimed);
                if forgotten {
                    copy = HolderCopy::Unread;
                }
            }
            // A change that removes the record here would bring an older one back to its readers.
            Some(RecordMove::Newest { .. }) => return KeyHold::Moving,
            Some(RecordMove::Released) | None => {}
        }
        KeyHold::Held {
            state: record,
            origin,
            copy,
        }
    }

    fn takes_part(&self) -> bool {
        self.moves.is_some()
    }

    fn demand(&mut self, key: &BranchKey) {
        if let Some(moves) = &mut self.moves {
            moves.demand(self.runtime, key);
        }
    }
}

#[cfg(test)]
#[path = "lookup_tests.rs"]
mod tests;
