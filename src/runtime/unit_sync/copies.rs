//! A replica's side of a sync: whether this server's copy of a unit has reached what the unit's
//! owner saved.
//!
//! Layer: data plane.
//!
//! - **Owns.** Following the tasks that copy one unit for as long as the unit's owner asks, waking
//!   them while the copy is behind, having the copies they keep in memory stored, and forcing the
//!   stored copies to disk.
//! - **Depends on.** The replica tasks and writers of the unit's placement, the state store and the
//!   marks the owner names.
//! - **Must not know.** How a copy travels or is installed, how the owner's question reached this
//!   server, or the statement behind it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a sync follows a unit's copy only until the copy has reached the marks"
    )
)]

use std::convert::Infallible;

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use nervix_checkpoint_replication::SaveAnswer;
use nervix_interconnect::{
    BranchCheckpointCursor,
    domain_sync::{StateMark, UnitCopyRequest, UnitCopyStatus},
};
use nervix_models::{CheckpointRevision, ClusterNodeName, NodeUnitRef};
use nervix_primitives::sync::watch;
use thiserror::Error;

use super::{UnitSaves, UnitSignals};
use crate::runtime::{
    Runtime, RuntimeStateKind, RuntimeStateStore, state_store::RuntimeStatePlacement,
};

/// Why a server can take no copy of a unit any more.
#[derive(Debug, Error)]
pub(crate) enum UnitCopyError {
    #[error("this server stores no runtime state, so it keeps no copy of another server's")]
    NoStore,
    #[error(
        "failed to read which copy of {} '{}' unit {:?} this server stores",
        .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Read { unit: NodeUnitRef },
    #[error(
        "failed to store the copy of {} '{}' unit {:?} this server holds in memory",
        .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Store { unit: NodeUnitRef },
    #[error(
        "failed to force the copy of {} '{}' unit {:?} to disk",
        .unit.node.kind.as_str(), .unit.node.identifier, .unit.unit
    )]
    Flush { unit: NodeUnitRef },
}

/// Where the tasks that copy one unit tell a sync that they finished a round.
///
/// The tasks keep it for as long as they run, and a sync that follows the unit keeps a receiver,
/// which ends with the last of them. A unit nobody syncs has no receiver, and its rounds tell
/// nobody anything.
#[derive(Debug, Clone, Default)]
pub(in crate::runtime) struct UnitCopies {
    rounds: watch::Sender<Option<BranchRound>>,
}

/// What this server holds of a unit's branches after one round of the task that copies them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct BranchRound {
    /// The branch list the round followed.
    pub(in crate::runtime) list: Option<CheckpointRevision>,
    /// How far the round read the owner's catalog of branch checkpoints.
    pub(in crate::runtime) catalog: Option<BranchCheckpointCursor>,
    /// How many branches the list names whose newest state in that catalog this server does not
    /// hold.
    pub(in crate::runtime) lacking: usize,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each task that copies a unit reports every round it finishes"
    )
)]
impl UnitCopies {
    /// Whether a sync follows the unit, and wants to know what a round left behind.
    pub(in crate::runtime) fn is_followed(&self) -> bool {
        self.rounds.receiver_count() > 0
    }

    /// Record what the task that copies the unit's branches holds after its round. The sync looks at
    /// it once the round is finished.
    pub(in crate::runtime) fn record_branches(&self, round: BranchRound) {
        self.rounds.send_if_modified(|recorded| {
            *recorded = Some(round);
            false
        });
    }

    /// Forget what the task that copied the unit's branches held, because another task takes its
    /// place under the identity a change gave the unit. The sync that follows the unit looks again
    /// once that task has finished a round.
    pub(in crate::runtime) fn forget_branches(&self) {
        self.rounds.send_if_modified(|recorded| {
            *recorded = None;
            false
        });
    }

    /// Have the sync that follows the unit, if one does, look at what the unit's tasks hold now.
    pub(in crate::runtime) fn finish_round(&self) {
        if self.is_followed() {
            self.rounds.send_modify(|_| {});
        }
    }
}

/// This server's copy of a unit, as a sync follows it until it has reached the marks.
struct FollowedCopy<'a> {
    runtime: &'a Runtime,
    store: &'a RuntimeStateStore,
    unit: &'a NodeUnitRef,
    /// The rounds of the tasks that copy the unit. It ends once those tasks were replaced.
    rounds: watch::Receiver<Option<BranchRound>>,
    /// The states the unit keeps once, in the order of the marks.
    states: Vec<FollowedState>,
    /// The state of the unit's branches, when the unit keeps one for each.
    branches: Option<FollowedBranches>,
}

/// One state the unit keeps once.
struct FollowedState {
    placement: RuntimeStatePlacement,
    mark: CheckpointRevision,
    /// The writer of a copy this server takes into memory first, and stores on a schedule of its
    /// own. Every other copy is stored before this server counts it as taken.
    writer: Option<UnitSaves>,
}

/// The state the unit keeps for each of its branches.
struct FollowedBranches {
    /// Where the unit's branch list is placed. The task that copies the list copies the branches.
    list_placement: RuntimeStatePlacement,
    /// The branch list that names every branch the owner had when it saved, when it had one.
    list: Option<CheckpointRevision>,
    /// How far the owner's catalog reached once every branch had saved.
    catalog: BranchCheckpointCursor,
}

/// What this server held of a unit at one look. A round that changed none of it copied nothing.
#[derive(Debug, PartialEq, Eq)]
struct CopyReading {
    /// The revision stored of each state the unit keeps once, in the order of the marks.
    stored: Vec<Option<CheckpointRevision>>,
    branches: Option<BranchRound>,
}

impl FollowedState {
    /// The revision this server stores of the state. A newer copy that is only in memory is stored
    /// first while the stored one is behind the mark.
    async fn stored(
        &self,
        store: &RuntimeStateStore,
        unit: &NodeUnitRef,
    ) -> error_stack::Result<Option<CheckpointRevision>, UnitCopyError> {
        let read = || {
            store
                .latest_checkpoint_revision(&self.placement)
                .change_context_lazy(|| UnitCopyError::Read { unit: unit.clone() })
        };
        let stored = read()?;
        if stored >= Some(self.mark) {
            return Ok(stored);
        }
        let Some(writer) = &self.writer else {
            return Ok(stored);
        };
        match writer.ask().answer().await {
            // A writer that was replaced stored what it did, and the tasks that replaced the unit's
            // are looked up next.
            SaveAnswer::Saved | SaveAnswer::Interrupted => read(),
            SaveAnswer::Failed => Err(Report::new(UnitCopyError::Store { unit: unit.clone() })),
        }
    }
}

impl FollowedBranches {
    /// Whether this server held every branch at what the owner had saved of it after `round`.
    ///
    /// A round judges the branches by the list and the catalog it read, so both have to be at least
    /// as new as what the owner had when it saved.
    fn are_held_after(&self, round: Option<BranchRound>) -> bool {
        let Some(round) = round else {
            return false;
        };
        let Some(catalog) = round.catalog else {
            return false;
        };
        round.lacking == 0
            && round.list >= self.list
            && catalog.epoch == self.catalog.epoch
            && catalog.sequence >= self.catalog.sequence
    }
}

impl FollowedCopy<'_> {
    /// Look at what this server holds of the unit.
    async fn read(&mut self) -> error_stack::Result<CopyReading, UnitCopyError> {
        // The round is marked as seen before anything is read, so a round that finishes meanwhile
        // ends the wait that follows.
        let branches = *self.rounds.borrow_and_update();
        let mut stored = Vec::with_capacity(self.states.len());
        for state in &self.states {
            stored.push(state.stored(self.store, self.unit).await?);
        }
        Ok(CopyReading { stored, branches })
    }

    /// Where the copies are placed that `reading` finds behind their marks.
    fn behind<'c>(
        &'c self,
        reading: &'c CopyReading,
    ) -> impl Iterator<Item = &'c RuntimeStatePlacement> {
        let states = self
            .states
            .iter()
            .zip(&reading.stored)
            .filter(|(state, stored)| **stored < Some(state.mark))
            .map(|(state, _)| &state.placement);
        let mut list = None;
        if let Some(branches) = &self.branches
            && !branches.are_held_after(reading.branches)
        {
            list = Some(&branches.list_placement);
        }
        states.chain(list)
    }

    /// Whether the copy has reached the marks already.
    async fn has_reached_marks(&mut self) -> error_stack::Result<bool, UnitCopyError> {
        let reading = self.read().await?;
        Ok(self.behind(&reading).next().is_none())
    }

    /// Have the unit's tasks copy from its owner until the copy has reached the marks.
    ///
    /// A woken task asks the owner for its newest state, so one full round after the wake is enough
    /// unless the round failed. As long as rounds bring something the next one follows at once, and
    /// a round that brought nothing is repeated after the pause this server leaves before it asks
    /// another one again: nothing announces that whatever failed it is over.
    async fn catch_up(&mut self) -> error_stack::Result<(), UnitCopyError> {
        // What this server held when the tasks were last woken.
        let mut woken_at = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let reading = self.read().await?;
            let brought_nothing = woken_at.as_ref() == Some(&reading);
            let mut is_behind = false;
            let mut takes_offers = false;
            for placement in self.behind(&reading) {
                is_behind = true;
                // The owner of a copy this server declined offers its newest state again once this
                // server says that it takes offers, which wakes the task. Until then a round would
                // only repeat what made this server decline.
                if self.runtime.declines_offers_of(placement) {
                    continue;
                }
                takes_offers = true;
                if !brought_nothing {
                    self.runtime.ask_owner_for_newest(placement);
                }
            }
            if !is_behind {
                return Ok(());
            }
            if !brought_nothing {
                woken_at = Some(reading);
            }
            let repeats = brought_nothing && takes_offers;
            nervix_primitives::select! {
                finished = self.rounds.changed() => {
                    if finished.is_err() {
                        // The unit's tasks were replaced. Whoever follows the copy looks up their
                        // successors once this server announces them.
                        std::future::pending::<()>().await;
                    }
                }
                () = nervix_primitives::declare_timer!(
                    retry,
                    "a round that copied nothing for a sync failed, and nothing announces when it would succeed",
                    setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                        self.runtime.branch_follow_retry_interval()
                    )
                ), if repeats => {
                    woken_at = None;
                }
            }
        }
    }
}

impl Runtime {
    /// Tell `announce` whether the copy of a unit that this server, `server`, keeps has reached the
    /// marks of `request`: what it is now, and each time that changes, until the caller drops the
    /// future.
    ///
    /// A copy counts once this server stored it, because a failover starts from stored copies, and,
    /// when the request asks for that, once it is forced to disk. The unit's own tasks fetch it, at
    /// once and beside the offers of its owner. The future ends only when this server can store no
    /// copy any more.
    pub(crate) async fn follow_unit_copy(
        &self,
        server: &ClusterNodeName,
        request: &UnitCopyRequest,
        mut announce: impl FnMut(UnitCopyStatus),
    ) -> error_stack::Result<Infallible, UnitCopyError> {
        let Some(store) = &self.inner.state_store else {
            return Err(Report::new(UnitCopyError::NoStore));
        };
        let mut announced = None;
        let mut announce = |status| {
            if announced != Some(status) {
                announced = Some(status);
                announce(status);
            }
        };
        // Whether the copy was forced to disk since it last reached the marks.
        let mut forced = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut signals = UnitSignals::subscribe(self, &request.domain);
            let Some(mut copy) = self.followed_copy(server, store, request) else {
                forced = false;
                announce(UnitCopyStatus::Behind);
                signals.changed().await;
                continue;
            };
            if !copy.has_reached_marks().await? {
                forced = false;
                announce(UnitCopyStatus::Behind);
                nervix_primitives::select! {
                    () = signals.changed() => continue,
                    caught_up = copy.catch_up() => caught_up?,
                }
            }
            // The unit's tasks look for what their rounds left behind only while somebody follows
            // them, and a copy that has reached the marks stays there for as long as this server
            // keeps it.
            drop(copy);
            if request.durable && !forced {
                store
                    .synchronize()
                    .await
                    .change_context_lazy(|| UnitCopyError::Flush {
                        unit: request.unit.clone(),
                    })?;
                forced = true;
            }
            announce(UnitCopyStatus::Held);
            signals.changed().await;
        }
    }

    /// Have the task that keeps this server's copy at `placement` ask the unit's owner for its newest
    /// state.
    fn ask_owner_for_newest(&self, placement: &RuntimeStatePlacement) {
        // The task that copies the branches asks for nothing that the owner's last offer says this
        // server holds, and that offer may be older than what the sync waits for.
        if let Some(list) = self.branch_lifecycle(placement) {
            list.ask_for_newest();
            return;
        }
        self.inner
            .state_replication_routing
            .with_replication(placement, |replication| replication.announced());
    }

    /// The copy that this server, `server`, keeps of the unit `request` names, or nothing while it
    /// is not one of the unit's replicas, or has not installed the revision the owner saved the unit
    /// under.
    fn followed_copy<'a>(
        &'a self,
        server: &ClusterNodeName,
        store: &'a RuntimeStateStore,
        request: &'a UnitCopyRequest,
    ) -> Option<FollowedCopy<'a>> {
        let UnitCopyRequest {
            domain,
            unit,
            marks,
            ..
        } = request;
        let assignment = self.installed_assignment(domain, unit)?;
        let owners = assignment.checkpoint_owners.as_ref()?;
        if !owners.replicas.contains(server) {
            return None;
        }
        let mut writers = HashMap::<RuntimeStateKind, UnitSaves>::default();
        let rounds = {
            let execution = self.inner.executions.get(domain)?;
            let tasks = execution.placement_tasks.get(unit)?;
            for writer in &tasks.checkpoints {
                writers.insert(writer.state(), writer.saves().clone());
            }
            tasks.copies.rounds.subscribe()
        };
        let mut list = None;
        let mut states = Vec::with_capacity(marks.states.len());
        for StateMark { state, revision } in &marks.states {
            let placement = self.copied_unit_state(domain, unit, state.kind())?;
            if placement.state != *state {
                return None;
            }
            if state.kind() == RuntimeStateKind::BranchLru {
                list = Some(*revision);
            }
            states.push(FollowedState {
                placement,
                mark: *revision,
                writer: writers.remove(&state.kind()),
            });
        }
        let branches = match marks.branches {
            Some(catalog) => Some(FollowedBranches {
                list_placement: self.copied_unit_state(
                    domain,
                    unit,
                    RuntimeStateKind::BranchLru,
                )?,
                list,
                catalog,
            }),
            None => None,
        };
        Some(FollowedCopy {
            runtime: self,
            store,
            unit,
            rounds,
            states,
            branches,
        })
    }
}

#[cfg(test)]
#[path = "copies_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "copies_shuttle_tests.rs"]
mod shuttle_tests;
