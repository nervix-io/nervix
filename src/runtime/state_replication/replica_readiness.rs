//! Layer: data plane.
//! Owns: a replica's answers to the owners whose offers it let go, whether it takes their offers
//! again, and telling each owner the newest answer, also when membership drops the owner before it
//! heard it.
//! May depend on: the replicated states this node holds, their routes and assignments, the
//! interconnect dispatcher and what membership says of an owner.
//! Must not know: what a checkpoint holds, how a replica fetches or installs it, Plexus parsing,
//! or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_models::CheckpointLineage;
use nervix_primitives::{
    collections::dash_map::Entry,
    sync::atomic::{AtomicU64, Ordering},
};

use super::*;
use crate::runtime::remote_dispatch::RemoteDispatchError;

#[cfg(test)]
#[path = "replica_readiness_tests.rs"]
mod connection_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "replica_readiness_shuttle_tests.rs"]
mod shuttle_tests;

/// What a replica says it is ready or not for: one replicated state of one unit, never a branch.
///
/// A branch-keyed entity's replica answers for the entity's branch lifecycle, which covers every
/// branch's state, and a materialized relay's replica answers for the relay unit as a whole. The
/// type has no branch, so no branch can become a key of the ledger.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct ReadinessScope {
    unit: DomainNodeUnitRef,
    state: RuntimeState,
}

impl ReadinessScope {
    /// The scope a replica answers for when it takes or lets go an offer of `placement`.
    fn of(placement: &RuntimeStatePlacement) -> Self {
        let answered = placement.readiness_placement();
        Self {
            unit: answered.unit_ref(),
            state: answered.state,
        }
    }

    /// The unit-level placement this scope names, which the owner resolves.
    fn placement(&self) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: self.unit.entity.domain.clone(),
            state: self.state,
            kind: self.unit.entity.node.kind,
            identifier: self.unit.entity.node.identifier.clone(),
            unit: self.unit.unit,
            branch_key: None,
        }
    }
}

/// The offers one owner makes this replica of one scope.
///
/// Every owner is answered on its own. A former owner's last offer can arrive after the schedule
/// named another one, and an answer to it says nothing to the other.
#[derive(Clone, PartialEq, Eq, Hash)]
struct OwnerOffers {
    scope: ReadinessScope,
    owner: ClusterNodeName,
}

impl OwnerOffers {
    fn of(placement: &RuntimeStatePlacement, owner: &ClusterNodeName) -> Self {
        Self {
            scope: ReadinessScope::of(placement),
            owner: owner.clone(),
        }
    }
}

/// What a replica answers an owner about its offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// The replica let an offer go, and says so until it takes the owner's offers again.
    NotReady,
    /// A copy arrived damaged, or the replica's store did not take one, so the replica takes no
    /// more offers for as long as it runs. That holds for the owner's `history` and the ones before
    /// it. An owner makes every offer anew in a later one, so the replica takes offers again once
    /// its own schedule names a later one.
    NotReadyInThisRun { history: CheckpointLineage },
    /// The replica takes the owner's offers again.
    Ready,
}

impl Answer {
    /// Whether the replica has refused every offer of the owner's `history` for the rest of its
    /// run.
    fn refuses_for_good(self, history: CheckpointLineage) -> bool {
        match self {
            Self::NotReadyInThisRun { history: refused } => refused >= history,
            Self::NotReady | Self::Ready => false,
        }
    }

    /// The answer as the owner hears it.
    fn as_remote(self) -> nervix_interconnect::ReplicaReadiness {
        match self {
            Self::NotReady | Self::NotReadyInThisRun { .. } => {
                nervix_interconnect::ReplicaReadiness::NotReady
            }
            Self::Ready => nervix_interconnect::ReplicaReadiness::Ready,
        }
    }
}

/// An answer, with the number that orders it among everything this run of the node says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct NumberedAnswer {
    answer: Answer,
    number: u64,
}

/// The newest answer to one owner.
struct Note {
    said: NumberedAnswer,
    /// Whether a task is telling the owner. Each note has at most one, which goes on until the
    /// owner heard the newest answer, so an older answer is never on its way beside a newer one.
    telling: bool,
}

/// Whether a caller that noted an answer has to have the owner told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "an owner hears an answer only from a task that tells it"]
enum Telling {
    /// The owner has something to hear, and no task is telling it yet.
    Start,
    /// The owner has nothing new to hear, or the task that is telling it tells it this too.
    Settled,
}

/// What this replica answered the owners whose offers it let go.
///
/// An owner offers nothing to a replica that is not ready. So a note goes only once its owner heard
/// that the replica takes its offers again, never because the schedule changed or because the
/// owner is away. An offer the replica takes reaches the ledger only when its copy cannot be kept.
#[derive(Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a replica notes what it answered an owner whose offer it let go or whose copy \
                  it could not keep, and drops the note once the owner heard that it takes its \
                  offers again; no other offer reaches the ledger",
        key = "one replicated state of one unit, and one node that offered copies of it in this \
               run while this replica could not take them",
        bound = "one shard operation per offer let go, look at what is noted or answer heard; no \
                 guard is held across an await"
    )
)]
pub(in crate::runtime) struct ReplicaReadinessLedger {
    notes: DashMap<OwnerOffers, Note, RandomState>,
    /// The number of the last answer of this run, to any owner. An answer takes its number while
    /// its note is held, so the numbers of one note's answers rise in the order of the answers,
    /// and the owner tells a newer one from an older one that arrives late.
    numbers: AtomicU64,
}

impl ReplicaReadinessLedger {
    /// The number of this run's next answer.
    fn next_number(&self) -> u64 {
        self.numbers
            .fetch_add(1, Ordering::Relaxed)
            .checked_add(1)
            .assured("a run gives fewer than 2^64 readiness answers")
    }

    /// Note the answer `decide` makes of the one noted for `offers` so far, if it makes one.
    ///
    /// The note is held while `decide` looks whether this node takes the offers. Whoever makes that
    /// true publishes it first and looks at the notes afterwards. So `decide` sees what was
    /// published, or whoever published it sees this note. An answer whose cause has gone is never
    /// left behind.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the decision looks at published assignments and routes and \
                                   at the owner's history, which is one short read of a shard, \
                                   and never waits")
    )]
    fn note(
        &self,
        offers: &OwnerOffers,
        decide: impl FnOnce(Option<Answer>) -> Option<Answer>,
    ) -> Telling {
        let started = match self.notes.entry(offers.clone()) {
            Entry::Occupied(mut noted) => {
                let Some(answer) = decide(Some(noted.get().said.answer)) else {
                    return Telling::Settled;
                };
                let note = noted.get_mut();
                note.said = NumberedAnswer {
                    answer,
                    number: self.next_number(),
                };
                !std::mem::replace(&mut note.telling, true)
            }
            Entry::Vacant(free) => {
                let Some(answer) = decide(None) else {
                    return Telling::Settled;
                };
                drop(free.insert(Note {
                    said: NumberedAnswer {
                        answer,
                        number: self.next_number(),
                    },
                    telling: true,
                }));
                true
            }
        };
        if started {
            Telling::Start
        } else {
            Telling::Settled
        }
    }

    /// Answer an offer in the owner's `history` that this replica let go. `takes_offers` looks
    /// once more whether the replica takes the offers after all.
    ///
    /// When it does, the owner still has to make this offer again. It may have made it after it
    /// heard an earlier "ready", so it is told so under a new number each time.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous look at its published \
                                   assignment, route and owner history")
    )]
    fn offer_let_go(
        &self,
        offers: &OwnerOffers,
        history: CheckpointLineage,
        takes_offers: impl FnOnce() -> bool,
    ) -> Telling {
        self.note(offers, |noted| {
            if noted.is_some_and(|answer| answer.refuses_for_good(history)) {
                return None;
            }
            if takes_offers() {
                return Some(Answer::Ready);
            }
            match noted {
                Some(Answer::NotReady) => None,
                Some(Answer::NotReadyInThisRun { .. } | Answer::Ready) | None => {
                    Some(Answer::NotReady)
                }
            }
        })
    }

    /// Refuse every further offer in the owner's `history` for as long as this node runs.
    /// `owner_history` reads which history this node's schedule names for the owner.
    ///
    /// Once that is a later one, nothing is noted. The owner makes every offer anew in it, and
    /// nobody would look at a refusal of the history before it any more.
    ///
    /// Each refusal is told under a new number. Another copy that could not be kept shows that the
    /// owner may have gone on offering, and then it did not count the refusal before. The replica
    /// task refuses once in a round, however many copies of the round it could not keep.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous read of the owner's \
                                   history, which its schedule names")
    )]
    fn refuse_for_good(
        &self,
        offers: &OwnerOffers,
        history: CheckpointLineage,
        owner_history: impl FnOnce() -> CheckpointLineage,
    ) -> Telling {
        self.note(offers, |noted| {
            if owner_history() > history {
                return None;
            }
            let history = match noted {
                Some(Answer::NotReadyInThisRun { history: refused }) => refused.max(history),
                Some(Answer::NotReady | Answer::Ready) | None => history,
            };
            Some(Answer::NotReadyInThisRun { history })
        })
    }

    /// Take back that this replica refuses `offers`, when `takes_offers_in` finds that it takes
    /// them now. It gives the history of the owner in which this node takes them, and a replica
    /// that refused every offer of that history for good goes on refusing. An owner that was told
    /// nothing of the kind has every replica ready already.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous look at its published \
                                   assignment, route and owner history")
    )]
    fn take_back(
        &self,
        offers: &OwnerOffers,
        takes_offers_in: impl FnOnce() -> Option<CheckpointLineage>,
    ) -> Telling {
        self.note(offers, |noted| {
            let refusal = noted?;
            if refusal == Answer::Ready {
                return None;
            }
            let history = takes_offers_in()?;
            if refusal.refuses_for_good(history) {
                return None;
            }
            Some(Answer::Ready)
        })
    }

    /// The offers this replica refuses, in the order in which it refused them. The map keeps them
    /// in an order every process draws anew.
    fn refused(&self) -> impl Iterator<Item = OwnerOffers> {
        let mut refused = BTreeMap::new();
        for noted in &self.notes {
            let said = noted.value().said;
            if said.answer != Answer::Ready {
                refused.insert(said.number, noted.key().clone());
            }
        }
        refused.into_values()
    }

    /// The newest answer to the owner of `offers`, while there is one.
    fn newest(&self, offers: &OwnerOffers) -> Option<NumberedAnswer> {
        self.notes.get(offers).map(|noted| noted.value().said)
    }

    /// Record that the owner of `offers` heard the answer numbered `number`. Whether that was the
    /// newest one, which ends the telling. A note whose owner heard that the replica takes its
    /// offers again is dropped.
    fn heard(&self, offers: &OwnerOffers, number: u64) -> bool {
        let Entry::Occupied(mut noted) = self.notes.entry(offers.clone()) else {
            return true;
        };
        let note = noted.get_mut();
        if note.said.number != number {
            return false;
        }
        if note.said.answer == Answer::Ready {
            noted.remove();
        } else {
            note.telling = false;
        }
        true
    }

    /// Record that nothing tells the owner of `offers` any more, although it has not heard the
    /// newest answer. The next answer starts another telling.
    fn stopped_telling(&self, offers: &OwnerOffers) {
        if let Some(mut noted) = self.notes.get_mut(offers) {
            noted.value_mut().telling = false;
        }
    }

    /// Tell the owner of `offers` the newest answer until it heard it, and every newer one that is
    /// noted meanwhile.
    ///
    /// `send` gives up when membership drops the owner. The owner keeps what it heard before, so
    /// it would go on without offering anything to a replica that takes its offers again. So the
    /// newest answer waits for `owner_returned` and sets out again. No timer is armed: membership
    /// wakes the wait, and each further send follows a change of membership or a newer answer.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the send to the owner and the wait for \
                                   its return; each is analysed where it is written")
    )]
    async fn until_heard<Sent, Returned>(
        &self,
        offers: &OwnerOffers,
        mut send: impl FnMut(NumberedAnswer) -> Sent,
        mut owner_returned: impl FnMut() -> Returned,
    ) -> Result<(), Report<RemoteDispatchError>>
    where
        Sent: Future<Output = Result<(), Report<RemoteDispatchError>>>,
        Returned: Future<Output = ()>,
    {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(newest) = self.newest(offers) else {
                return Ok(());
            };
            let Err(unheard) = send(newest).await else {
                if self.heard(offers, newest.number) {
                    return Ok(());
                }
                continue;
            };
            if !matches!(
                unheard.current_context(),
                RemoteDispatchError::TargetLeft { .. }
            ) {
                self.stopped_telling(offers);
                return Err(unheard);
            }
            debug!(
                error = %format_args!("{unheard:#}"),
                "what a replica answers an owner about its offers waits until the owner is back"
            );
            owner_returned().await;
        }
    }
}

impl RuntimeStatePlacement {
    /// The placement a replica says it is ready or not for when it takes or lets go an offer of
    /// this placement: the entity's branch lifecycle for the state of one of its branches, and
    /// the unit's placement, without a branch, otherwise.
    pub(in crate::runtime) fn readiness_placement(&self) -> RuntimeStatePlacement {
        match self.branch_lifecycle() {
            Some(lifecycle) => lifecycle,
            None => RuntimeStatePlacement {
                checkpoint_lineage: CheckpointLineage::new(0).into(),
                branch_key: None,
                ..self.clone()
            },
        }
    }
}

impl Runtime {
    /// Whether this node takes `owner`'s offers of `placement`, as far as its schedule goes: it
    /// installed the one that names `owner` the state's owner and this node one of its replicas,
    /// and a scenario does not have it decline every offer.
    ///
    /// This asks about the placement a replica answers for, so an offer of one branch's state is
    /// judged by the entity's branch lifecycle. Whether the schedule names that branch's state is
    /// for the entity's replica task to find out. The state may have ended, and then nobody needs
    /// the copy, or this node's next schedule names it, which the task waits for.
    pub(super) fn takes_offers_of(
        &self,
        placement: &RuntimeStatePlacement,
        owner: &ClusterNodeName,
    ) -> bool {
        if self.inner.fault_injection.state_replicas_decline_offers() {
            return false;
        }
        self.state_replica_assignment_is_current(&placement.readiness_placement(), owner)
    }

    /// Answer `owner`, whose offer of `placement` in its `history` this node let go: that it is not
    /// ready, unless it told `owner` so already, or that it is ready again, when it takes the
    /// offers by now.
    ///
    /// The second look asks at least what [`Self::takes_offers_of`] asked the offer. If it asked
    /// less, this node could refuse every offer and answer each that it is ready again, and the
    /// two nodes would go on like that without end.
    pub(super) fn answer_offer_let_go(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        history: CheckpointLineage,
    ) {
        let offers = OwnerOffers::of(placement, owner);
        // The scenario's switch is read before the note is held, so no lock is taken under it.
        let declines_every_offer = self.inner.fault_injection.state_replicas_decline_offers();
        let telling = self
            .inner
            .replica_readiness
            .offer_let_go(&offers, history, || {
                !declines_every_offer && self.takes_answered_offers(&offers).is_some()
            });
        self.tell_owner(telling, offers);
        if declines_every_offer {
            self.say_ready_once_declines_end();
        }
    }

    /// Tell `owner` that this node takes no more offers of `placement` in the owner's `history`
    /// for as long as it runs, because a copy arrived damaged or its store did not take one.
    /// Once this node's schedule names a later history of the owner, nothing is refused: the owner
    /// offers everything it holds anew in it.
    pub(in crate::runtime) fn refuse_offers_for_good(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        history: CheckpointLineage,
    ) {
        let offers = OwnerOffers::of(placement, owner);
        let telling = self
            .inner
            .replica_readiness
            .refuse_for_good(&offers, history, || {
                self.owner_lineage_of_unit(&offers.scope.unit)
            });
        self.tell_owner(telling, offers);
    }

    /// Tell `owner` that this node is ready again for its offers of `placement`, when it told it
    /// the opposite and takes them now. The replica task of a state does so when it starts, which
    /// is when this node keeps a copy to take the offers into.
    pub(in crate::runtime) fn say_ready_if_declined(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
    ) {
        self.take_back_where_ready(OwnerOffers::of(placement, owner));
    }

    /// Tell every owner this node said it was not ready to that it is ready again, when it takes
    /// that owner's offers now: once the installed schedule changed or names a later history of an
    /// owner, or a scenario stops having it decline.
    pub(in crate::runtime) fn say_ready_where_declined(&self) {
        for offers in self.inner.replica_readiness.refused() {
            self.take_back_where_ready(offers);
        }
    }

    fn take_back_where_ready(&self, offers: OwnerOffers) {
        if self.inner.fault_injection.state_replicas_decline_offers() {
            self.say_ready_once_declines_end();
            return;
        }
        let telling = self
            .inner
            .replica_readiness
            .take_back(&offers, || self.takes_answered_offers(&offers));
        self.tell_owner(telling, offers);
    }

    /// The owner's history in which this node takes `offers` now, or nothing while it takes none.
    /// It takes them when its schedule has it replicate the state from that owner, and it keeps a
    /// copy to take them into.
    ///
    /// It reads publications and one shard of the histories, and never waits, so it can run while a
    /// note is held. A schedule's histories are stored before its assignments are published, so
    /// whoever finds the assignment finds the history that goes with it, or a later one.
    fn takes_answered_offers(&self, offers: &OwnerOffers) -> Option<CheckpointLineage> {
        let answered = offers.scope.placement();
        if !self.state_replica_assignment_is_current(&answered, &offers.owner)
            || !self.keeps_replica_copy(&answered)
        {
            return None;
        }
        Some(self.owner_lineage_of_unit(&offers.scope.unit))
    }

    /// Whether this node keeps a copy of the state `placement` places to take offers into. A
    /// materialized relay unit keeps one once a copy of any of its branches is installed.
    fn keeps_replica_copy(&self, placement: &RuntimeStatePlacement) -> bool {
        if placement.state.kind() == RuntimeStateKind::MaterializedRelay {
            return self
                .inner
                .state_replication_routing
                .materialized_unit(&placement.unit_ref())
                .is_some_and(|published| published.holds_current_state());
        }
        match self.inner.state_replication_routing.resolve(placement) {
            Some(route) => route.state().is_some(),
            None => false,
        }
    }

    /// Look at every note once more after a scenario that has every node decline its offers ended.
    /// A build without the harness declines none, so nothing calls this there.
    fn say_ready_once_declines_end(&self) {
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            runtime
                .inner
                .fault_injection
                .state_replica_offer_declines_ended()
                .await;
            runtime.say_ready_where_declined();
        }));
    }

    /// Start telling the owner of `offers` what this node noted for it, unless `telling` says that
    /// it has nothing to hear or that a task tells it already.
    fn tell_owner(&self, telling: Telling, offers: OwnerOffers) {
        if telling == Telling::Settled {
            return;
        }
        let runtime = self.clone();
        drop(self.inner.state_replication_tasks.spawn(async move {
            let ledger = &runtime.inner.replica_readiness;
            let Some(dispatcher) = runtime.inner.remote_dispatcher.load_full() else {
                ledger.stopped_telling(&offers);
                return;
            };
            let placement = offers.scope.placement().to_remote();
            let heard = ledger
                .until_heard(
                    &offers,
                    |said| {
                        dispatcher.dispatch(
                            &offers.owner,
                            Envelope::Control(
                                nervix_interconnect::ControlEnvelope::StateReplicaReadiness(
                                    nervix_interconnect::StateReplicaReadiness {
                                        placement: placement.clone(),
                                        readiness: said.answer.as_remote(),
                                        incarnation: dispatcher.local_node_incarnation(),
                                        counter: said.number,
                                    },
                                ),
                            ),
                        )
                    },
                    || dispatcher.target_returned(&offers.owner),
                )
                .await;
            if let Err(error) = heard {
                warn!(
                    destination = %offers.owner,
                    error = %format_args!("{error:#}"),
                    "failed to tell a runtime state owner whether this replica takes its offers"
                );
            }
        }));
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests what a replica answers for and what its ledger notes"
    )
)]
mod tests {
    use nervix_models::{ModelKind, SchemaFingerprint, UnitKind};

    use super::*;
    use crate::runtime::test_fixtures::{domain, named, string_branch_key};

    const HISTORY: CheckpointLineage = CheckpointLineage::new(4);
    const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(9);

    fn placement(
        kind: ModelKind,
        state: RuntimeState,
        branch_key: Option<BranchKey>,
    ) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain("shop"),
            state,
            kind,
            identifier: named("entity"),
            unit: Unit::try_from(UnitKind::Instance(1)).expect("instance 1 is representable"),
            branch_key,
        }
    }

    fn schema() -> SchemaFingerprint {
        SchemaFingerprint::from_digest([1; 32])
    }

    /// The offers `owner` makes of an ingestor's positions.
    fn offers_of(owner: &str) -> OwnerOffers {
        OwnerOffers::of(
            &placement(ModelKind::Ingestor, RuntimeState::KafkaOffset, None),
            &named(owner),
        )
    }

    /// A replica answers for a materialized relay unit as a whole, so two branches of one relay
    /// share one scope, and the placement it names carries no branch.
    #[test]
    fn a_relay_replica_answers_for_the_unit_not_the_branch() {
        let relay = RuntimeState::MaterializedRelay { schema: schema() };
        let acme = placement(ModelKind::Relay, relay, string_branch_key("tenant", "acme"));
        let beta = placement(ModelKind::Relay, relay, string_branch_key("tenant", "beta"));

        let scope = ReadinessScope::of(&acme);
        assert!(scope == ReadinessScope::of(&beta));
        assert_eq!(scope.placement(), placement(ModelKind::Relay, relay, None),);
    }

    /// A branch-keyed processor's replica answers for the entity's branch lifecycle.
    #[test]
    fn a_processor_replica_answers_for_the_branch_lifecycle() {
        let branch = placement(
            ModelKind::Deduplicator,
            RuntimeState::Deduplicator { schema: schema() },
            string_branch_key("tenant", "acme"),
        );
        let lifecycle = branch
            .branch_lifecycle()
            .assured("a deduplicator's branch state belongs to a branch lifecycle");

        assert_eq!(ReadinessScope::of(&branch).placement(), lifecycle);
    }

    /// The ledger has one task tell an owner once that the replica is not ready, however many
    /// offers it lets go, and once that it is ready again. The note then goes.
    #[test]
    fn the_ledger_tells_an_owner_each_answer_once() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || false),
            Telling::Start
        );
        let refused = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(refused.answer, Answer::NotReady);
        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || false),
            Telling::Settled
        );
        assert!(ledger.heard(&offers, refused.number));
        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || false),
            Telling::Settled
        );
        assert_eq!(ledger.newest(&offers), Some(refused));

        assert_eq!(ledger.take_back(&offers, || None), Telling::Settled);
        assert_eq!(ledger.take_back(&offers, || Some(HISTORY)), Telling::Start);
        let ready = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(ready.answer, Answer::Ready);
        assert!(ready.number > refused.number);
        assert_eq!(
            ledger.take_back(&offers, || Some(HISTORY)),
            Telling::Settled
        );
        assert!(ledger.heard(&offers, ready.number));

        assert_eq!(ledger.newest(&offers), None);
        assert_eq!(
            ledger.take_back(&offers, || Some(HISTORY)),
            Telling::Settled
        );
    }

    /// An offer the replica lets go although it takes the owner's offers by now is answered with
    /// another "ready" each time: the owner may have made it after it heard the one before.
    #[test]
    fn an_offer_let_go_too_late_is_asked_for_again_under_a_new_number() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || true),
            Telling::Start
        );
        let first = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(first.answer, Answer::Ready);
        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || true),
            Telling::Settled,
            "the task that is telling the owner tells it the newer answer too"
        );
        let second = ledger.newest(&offers).assured("the answer is noted");
        assert!(second.number > first.number);
        assert!(!ledger.heard(&offers, first.number));
        assert!(ledger.heard(&offers, second.number));
        assert_eq!(ledger.newest(&offers), None);
    }

    /// What a replica answers a former owner changes nothing for the owner the schedule names now.
    #[test]
    fn each_owner_is_answered_on_its_own() {
        let ledger = ReplicaReadinessLedger::default();
        let (former, current) = (offers_of("node-1"), offers_of("node-2"));

        assert_eq!(
            ledger.offer_let_go(&current, HISTORY, || false),
            Telling::Start
        );
        assert_eq!(
            ledger.offer_let_go(&former, HISTORY, || false),
            Telling::Start
        );
        assert_eq!(ledger.refused().count(), 2);
        assert_eq!(
            ledger.take_back(&current, || Some(HISTORY)),
            Telling::Settled
        );
        let ready = ledger.newest(&current).assured("the answer is noted");
        assert_eq!(ready.answer, Answer::Ready);
        assert!(ledger.refused().eq([former]));
    }

    /// A replica that can take the offers of several owners again tells them in the order in which
    /// it refused them, not in the order of the map that keeps its notes. A hash order of eight
    /// owners matches theirs only by a one-in-40,320 accident.
    #[test]
    fn refused_owners_are_told_in_the_order_they_were_refused() {
        let ledger = ReplicaReadinessLedger::default();
        let refused = [
            "node-6", "node-2", "node-8", "node-1", "node-5", "node-3", "node-7", "node-4",
        ]
        .map(offers_of);
        for offers in &refused {
            assert_eq!(
                ledger.offer_let_go(offers, HISTORY, || false),
                Telling::Start
            );
        }

        assert!(ledger.refused().eq(refused));
    }

    /// A replica that refused an owner's offers for the rest of its run goes on refusing those of
    /// that history, whatever its schedule says of the offers. It takes offers again once its
    /// schedule names a later history, in which the owner makes every offer anew.
    #[test]
    fn a_refusal_for_good_holds_for_the_owners_history() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.refuse_for_good(&offers, HISTORY, || HISTORY),
            Telling::Start
        );
        let refused = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(
            refused.answer.as_remote(),
            nervix_interconnect::ReplicaReadiness::NotReady
        );
        assert!(ledger.heard(&offers, refused.number));
        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || true),
            Telling::Settled
        );
        assert_eq!(
            ledger.take_back(&offers, || Some(HISTORY)),
            Telling::Settled
        );
        assert_eq!(ledger.take_back(&offers, || None), Telling::Settled);
        assert_eq!(ledger.newest(&offers), Some(refused));
        assert!(ledger.refused().eq([offers.clone()]));

        assert_eq!(
            ledger.take_back(&offers, || Some(LATER_HISTORY)),
            Telling::Start
        );
        let ready = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(ready.answer, Answer::Ready);
        assert!(ready.number > refused.number);
        assert_eq!(ledger.refused().count(), 0);
    }

    /// The owner went on into a later history before the replica's schedule named it, and a copy
    /// the owner offered in it arrives damaged. The refusal is about the later history, so the
    /// schedule that names it does not end the refusal, and neither does a copy of the history
    /// before it that arrives damaged as well.
    #[test]
    fn a_refusal_in_a_history_the_schedule_does_not_name_yet_outlasts_its_installation() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.refuse_for_good(&offers, LATER_HISTORY, || HISTORY),
            Telling::Start
        );
        assert_eq!(
            ledger.refuse_for_good(&offers, HISTORY, || HISTORY),
            Telling::Settled,
            "the task that is telling the owner tells it the newer answer too"
        );
        let refused = ledger.newest(&offers).assured("the answer is noted");

        assert_eq!(
            ledger.take_back(&offers, || Some(LATER_HISTORY)),
            Telling::Settled
        );
        assert_eq!(ledger.newest(&offers), Some(refused));
    }

    /// The replica's schedule names a later history of the owner already, and a copy the owner
    /// offered in the one before arrives damaged. The replica refuses nothing: the owner makes every
    /// offer anew once it goes on into the later history, and nobody would take the refusal back.
    #[test]
    fn a_copy_of_a_history_that_is_over_refuses_nothing() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.refuse_for_good(&offers, HISTORY, || LATER_HISTORY),
            Telling::Settled
        );
        assert_eq!(ledger.newest(&offers), None);
    }

    /// Another damaged copy shows that the owner went on offering after the replica refused every
    /// copy for good. So the replica tells it once more, under a new number.
    #[test]
    fn an_owner_that_goes_on_offering_is_told_of_a_refusal_for_good_again() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.refuse_for_good(&offers, HISTORY, || HISTORY),
            Telling::Start
        );
        let first = ledger.newest(&offers).assured("the answer is noted");
        assert!(ledger.heard(&offers, first.number));

        assert_eq!(
            ledger.refuse_for_good(&offers, HISTORY, || HISTORY),
            Telling::Start
        );
        let second = ledger.newest(&offers).assured("the answer is noted");
        assert_eq!(second.answer, first.answer);
        assert!(second.number > first.number);
    }

    /// An answer that nothing could send leaves its note, and the next answer is told again.
    #[test]
    fn the_answer_after_one_that_could_not_be_sent_is_told() {
        let ledger = ReplicaReadinessLedger::default();
        let offers = offers_of("node-1");

        assert_eq!(
            ledger.offer_let_go(&offers, HISTORY, || false),
            Telling::Start
        );
        ledger.stopped_telling(&offers);
        assert_eq!(ledger.take_back(&offers, || Some(HISTORY)), Telling::Start);
    }
}
