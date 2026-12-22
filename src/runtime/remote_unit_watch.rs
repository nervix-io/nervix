//! Learning when what another node publishes about the units it owns changes, by one held question
//! per owner node.
//!
//! Layer: data plane.
//! - **Owns.** For each kind of question, the one request this node keeps outstanding to each owner
//!   node that runs a unit something on this node waits on, naming every such unit there with what
//!   the owner last answered about it; and the waits that join a unit.
//! - **Depends on.** The interconnect's typed requests, retries and peer runs, and the kind of
//!   question, which says how a request names a unit and what an answer says about it.
//! - **Must not know.** Why a waiter waits, or what the owner reads to answer.
//!
//! A unit joins the request when its first wait joins it and leaves it when its last wait is
//! dropped, so a stopped waiter leaves nothing with the owner: the request goes again without the
//! unit, and the owner's handler of the withdrawn request ends with its stream. However many waits
//! join, the question to one owner holds one shared command slot. The owner answers once what it
//! publishes about a named unit differs from what the request names, at once when it does now, and
//! the first time a unit is named, when the request names nothing for it. This node then wakes that
//! unit's waits and asks again with what it learned. The question lives as long as the owner's run
//! and its link: a link that breaks carries it again once it returns, the next run of the owner is
//! asked afresh, and an owner that left is asked again only once it returns. Losing the owner wakes
//! no wait: the routing revision that names the unit's next owner does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::RetryEnd;

use super::*;

/// One kind of held question this node asks the owners of units it waits on.
pub(in crate::runtime) trait RemoteUnitQuestion:
    Sized + Send + Sync + 'static
{
    /// What an owner answers about one unit. Two equal answers say nothing changed.
    type Answer: Copy + PartialEq + Send + Sync + 'static;
    /// How the question names one unit to its owner.
    type Named: Clone + Send + Sync + 'static;
    /// The held request, naming every awaited unit with what this node learned of it.
    type Request: InterconnectRequest + Clone + Send + Sync + 'static;

    /// What the waits of this kind are about, for the log.
    const ABOUT: &'static str;

    /// The request that names `units`, each with what this node learned of it.
    fn request(units: Vec<(Self::Named, Option<Self::Answer>)>) -> Self::Request;

    /// The units an answer says changed, with what the owner answered about each. An empty answer
    /// says the owner stops and answers no more.
    fn changed(
        response: <Self::Request as InterconnectRequest>::Response,
    ) -> Vec<(DomainNodeUnitRef, Self::Answer)>;

    /// This node's waits of this kind.
    fn watches(runtime: &Runtime) -> &RemoteUnitWatches<Self>;
}

/// The units of one kind of question this node waits on, by the node that owns them.
pub(in crate::runtime) struct RemoteUnitWatches<Q: RemoteUnitQuestion> {
    /// An entry lives while one of its units is awaited, and its task keeps the one request
    /// outstanding to that node.
    owners: DashMap<ClusterNodeName, Arc<OwnerUnits<Q>>, RandomState>,
}

impl<Q: RemoteUnitQuestion> Default for RemoteUnitWatches<Q> {
    fn default() -> Self {
        Self {
            owners: DashMap::default(),
        }
    }
}

/// The units this node waits on at one owner. The publication changes whenever a unit joins or
/// leaves the set, so the owner's task asks again.
struct OwnerUnits<Q: RemoteUnitQuestion> {
    state: watch::Sender<OwnerUnitsState<Q>>,
}

struct OwnerUnitsState<Q: RemoteUnitQuestion> {
    units: HashMap<DomainNodeUnitRef, WatchedUnit<Q>>,
    /// The identity the next watched unit entry takes, so a wait never releases an entry that
    /// replaced the one it joined.
    next_entry: u64,
}

impl<Q: RemoteUnitQuestion> Default for OwnerUnitsState<Q> {
    fn default() -> Self {
        Self {
            units: HashMap::default(),
            next_entry: 0,
        }
    }
}

struct WatchedUnit<Q: RemoteUnitQuestion> {
    entry: u64,
    waiters: usize,
    /// How the request names the unit.
    named: Q::Named,
    /// What the owner last answered about the unit; nothing until its current run answered.
    known: Option<Q::Answer>,
    /// Advances each time the owner answers that the unit changed.
    changes: watch::Sender<u64>,
}

/// One wait for a unit another node owns. Dropping it withdraws the wait.
pub(in crate::runtime) struct RemoteUnitWait<Q: RemoteUnitQuestion> {
    owner: Arc<OwnerUnits<Q>>,
    unit: DomainNodeUnitRef,
    entry: u64,
    changes: watch::Receiver<u64>,
}

impl<Q: RemoteUnitQuestion> RemoteUnitWait<Q> {
    /// Resolves once the owner answered that the unit changed since the wait joined or was last
    /// armed.
    pub(in crate::runtime) async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            // The entry is dropped only once its last wait is, and this wait holds it.
            std::future::pending::<()>().await;
        }
    }

    /// Marks every answer so far seen, before the waiter reads the unit again.
    pub(in crate::runtime) fn arm(&mut self) {
        self.changes.borrow_and_update();
    }
}

impl<Q: RemoteUnitQuestion> Drop for RemoteUnitWait<Q> {
    fn drop(&mut self) {
        self.owner.state.send_if_modified(|state| {
            let Some(watched) = state.units.get_mut(&self.unit) else {
                return false;
            };
            if watched.entry != self.entry {
                return false;
            }
            watched.waiters = watched
                .waiters
                .checked_sub(1)
                .verified("every wait counted itself when it joined its entry");
            if watched.waiters > 0 {
                return false;
            }
            // The last wait left: the owner is asked again without the unit, so it keeps nothing
            // of this node's waits.
            state.units.remove(&self.unit);
            true
        });
    }
}

impl<Q: RemoteUnitQuestion> OwnerUnits<Q> {
    fn new() -> Self {
        Self {
            state: watch::channel(OwnerUnitsState::default()).0,
        }
    }

    /// Joins `owner`'s wait for `unit`, which changes its set when the unit was not awaited there
    /// yet.
    fn join(owner: &Arc<Self>, unit: DomainNodeUnitRef, named: Q::Named) -> RemoteUnitWait<Q> {
        let mut joined = None;
        owner.state.send_if_modified(|state| {
            let next_entry = state.next_entry;
            let watched = state
                .units
                .entry(unit.clone())
                .or_insert_with(|| WatchedUnit {
                    entry: next_entry,
                    waiters: 0,
                    named,
                    known: None,
                    changes: watch::channel(0).0,
                });
            watched.waiters = watched
                .waiters
                .checked_add(1)
                .assured("the waits of one unit are bounded by this node's waiters");
            let entry = watched.entry;
            joined = Some((entry, watched.changes.subscribe()));
            if entry == next_entry {
                state.next_entry = next_entry
                    .checked_add(1)
                    .assured("a node creates fewer than 2^64 watched unit entries");
            }
            // Only a unit not awaited before changes what the owner is asked about.
            entry == next_entry
        });
        let (entry, changes) = joined.verified("the publication's modification ran above");
        RemoteUnitWait {
            owner: owner.clone(),
            unit,
            entry,
            changes,
        }
    }

    /// The units the owner is asked about, each with what this node learned of it.
    fn awaited(&self) -> Vec<(Q::Named, Option<Q::Answer>)> {
        self.state
            .borrow()
            .units
            .values()
            .map(|watched| (watched.named.clone(), watched.known))
            .collect()
    }

    /// Records what the owner answered and wakes the waits of each unit that changed.
    fn learn(&self, changed: Vec<(DomainNodeUnitRef, Q::Answer)>) {
        // The set stays as it was, so the owner's task, which asks again after every answer, is
        // not woken.
        self.state.send_if_modified(|state| {
            for (unit, answer) in changed {
                let Some(watched) = state.units.get_mut(&unit) else {
                    continue;
                };
                if watched.known == Some(answer) {
                    continue;
                }
                watched.known = Some(answer);
                watched.changes.send_modify(|answers| {
                    *answers = answers
                        .checked_add(1)
                        .assured("an owner answers fewer than 2^64 times about one unit");
                });
            }
            false
        });
    }

    /// Forgets what a run of the owner that ended answered, so its next run is asked afresh. The
    /// waits stay as they are: the first answer of the next run wakes them.
    fn forget(&self) {
        self.state.send_if_modified(|state| {
            for watched in state.units.values_mut() {
                watched.known = None;
            }
            false
        });
    }
}

impl Runtime {
    /// Joins the wait for `unit`, which `owner`, another node, owns, naming it as `named`. Absent
    /// while this node has no interconnect, when no other node can own a unit.
    pub(in crate::runtime) fn await_remote_unit<Q: RemoteUnitQuestion>(
        &self,
        owner: &ClusterNodeName,
        unit: DomainNodeUnitRef,
        named: Q::Named,
    ) -> Option<RemoteUnitWait<Q>> {
        let dispatcher = self.inner.remote_dispatcher.load_full()?;
        let mut started = None;
        // The entry is held while the wait joins, so the owner's task, which leaves the map only
        // under the same entry once its set is empty, never leaves a joined wait without a task.
        let units = Q::watches(self)
            .owners
            .entry(owner.clone())
            .or_insert_with(|| {
                let units = Arc::new(OwnerUnits::new());
                started = Some(units.clone());
                units
            });
        let wait = OwnerUnits::join(&units, unit, named);
        drop(units);
        if let Some(units) = started {
            nervix_primitives::task::spawn(self.clone().ask_remote_unit_owner(
                dispatcher,
                owner.clone(),
                units,
            ));
        }
        Some(wait)
    }

    /// Keeps one request outstanding to `owner` naming every unit awaited there, until none is.
    async fn ask_remote_unit_owner<Q: RemoteUnitQuestion>(
        self,
        dispatcher: StdArc<RemoteDispatcher>,
        owner: ClusterNodeName,
        units: Arc<OwnerUnits<Q>>,
    ) {
        let mut changed = units.state.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            changed.borrow_and_update();
            let awaited = units.awaited();
            if awaited.is_empty() {
                let left = Q::watches(&self).owners.remove_if(&owner, |_, current| {
                    Arc::ptr_eq(current, &units) && current.state.borrow().units.is_empty()
                });
                if left.is_some() {
                    return;
                }
                // A wait joined since the set was read: ask for it.
                continue;
            }
            let request = Q::request(awaited);
            let asking = dispatcher
                .retry::<Q::Request>(&owner)
                .until_answered(|| dispatcher.request(&owner, request.clone()));
            let answer = nervix_primitives::select! {
                biased;
                set = changed.changed() => {
                    set.verified("the owner's units are held by this task");
                    continue;
                }
                answer = asking => answer,
            };
            let error = match answer {
                Ok(response) => {
                    let answered = Q::changed(response);
                    if !answered.is_empty() {
                        units.learn(answered);
                        continue;
                    }
                    // The owner stops and answers no more. Its next run is asked afresh, or the set
                    // that changed meanwhile is asked again.
                    units.forget();
                    match dispatcher.peer_run(&owner) {
                        Some(run) => nervix_primitives::select! {
                            biased;
                            set = changed.changed() => {
                                set.verified("the owner's units are held by this task");
                            }
                            () = dispatcher.peer_run_ended(&owner, run) => {}
                        },
                        None => nervix_primitives::select! {
                            biased;
                            set = changed.changed() => {
                                set.verified("the owner's units are held by this task");
                            }
                            () = dispatcher.target_returned(&owner) => {}
                        },
                    }
                    continue;
                }
                Err(error) => error,
            };
            match RetryEnd::of(&error) {
                // The run that answered is gone; the next one is asked afresh once a connection
                // to it carries the request.
                Some(RetryEnd::RunEnded) => units.forget(),
                Some(RetryEnd::MemberLeft) => {
                    units.forget();
                    nervix_primitives::select! {
                        biased;
                        set = changed.changed() => {
                            set.verified("the owner's units are held by this task");
                        }
                        () = dispatcher.target_returned(&owner) => {}
                    }
                }
                Some(RetryEnd::TransportStopped | RetryEnd::CallerStopped) => return,
                Some(RetryEnd::Unavoidable | RetryEnd::DeadlinePassed) | None => {
                    // No later send of this request avoids its failure, so it is not sent again
                    // until the set it names changes.
                    warn!(
                        %owner,
                        about = Q::ABOUT,
                        error = %format_args!("{error:#}"),
                        "the owner of awaited units cannot be asked about them; their waits follow \
                         routing and local changes only"
                    );
                    if changed.changed().await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_interconnect::{MaterializedUnitBranches, StatePlacementEnvelope};
    use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName, SchemaFingerprint, Unit};

    use super::*;
    use crate::runtime::{RuntimeState, materialized_unit_watch::MaterializedUnitQuestion};

    fn awaited_unit() -> (DomainNodeUnitRef, StatePlacementEnvelope) {
        let domain = DomainName::parse("watches").assured("valid test domain");
        let relay = ModelName::parse("profiles").assured("valid test relay");
        let unit = Unit::partition(1);
        (
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
                unit,
            ),
            StatePlacementEnvelope {
                domain,
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([3; 32]),
                },
                kind: ModelKind::Relay,
                identifier: relay,
                unit,
                branch_key: BranchKey::to_remote_key(&None),
            },
        )
    }

    /// However many waits join a unit, the owner is asked about it once, and the last wait to leave
    /// withdraws it, so the owner keeps nothing of this node's waits.
    #[test]
    fn a_unit_is_asked_about_once_and_leaves_with_its_last_wait() {
        let owner = Arc::new(OwnerUnits::<MaterializedUnitQuestion>::new());
        let (unit, named) = awaited_unit();
        let first = OwnerUnits::join(&owner, unit.clone(), named.clone());
        let second = OwnerUnits::join(&owner, unit, named);
        assert_eq!(owner.awaited().len(), 1);
        drop(first);
        assert_eq!(
            owner.awaited().len(),
            1,
            "a unit stays while one wait joins it"
        );
        drop(second);
        assert!(
            owner.awaited().is_empty(),
            "the last wait withdraws its unit"
        );
    }

    /// An answer wakes the waits of a unit only when it changes what this node learned of the
    /// unit, and a run that ended leaves its unit to be asked afresh.
    #[test]
    fn an_answer_wakes_a_unit_only_when_it_changed() {
        let owner = Arc::new(OwnerUnits::<MaterializedUnitQuestion>::new());
        let (unit, named) = awaited_unit();
        let mut wait = OwnerUnits::join(&owner, unit.clone(), named.clone());
        let held = MaterializedUnitBranches::Held {
            instance: 1,
            branch_generation: 1,
        };
        owner.learn(vec![(unit.clone(), held)]);
        assert!(wait.changes.has_changed().assured("the entry is alive"));
        wait.arm();
        owner.learn(vec![(unit.clone(), held)]);
        assert!(
            !wait.changes.has_changed().assured("the entry is alive"),
            "an answer that changes nothing wakes nobody"
        );
        assert_eq!(owner.awaited(), vec![(named.clone(), Some(held))]);
        owner.forget();
        assert_eq!(
            owner.awaited(),
            vec![(named, None)],
            "the next run of the owner is asked afresh"
        );
        assert!(
            !wait.changes.has_changed().assured("the entry is alive"),
            "forgetting an ended run wakes nobody"
        );
    }
}
