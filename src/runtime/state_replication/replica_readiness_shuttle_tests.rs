//! What a replica answers an owner whose offer it let go, while its schedule, further offers and the
//! owner's membership change beside the answer, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of those answers: an owner offers its newest copy to every
//!   replica that takes its offers, whatever changes beside an answer, and an owner has heard the
//!   newest answer once nothing tells it any more.
//! - **Depends on.** The production answer ledger and its delivery, the owner's production
//!   checkpoint replication and the Shuttle runner of the model harness.
//! - **Must not know.** What a checkpoint holds, the interconnect, or how a schedule is installed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ClusterNodeIncarnation, ModelKind};
use nervix_primitives::sync::{StdArc, atomic::AtomicBool, watch};

use super::*;
use crate::runtime::test_fixtures::{domain, named};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The run of the replica's node.
const REPLICA_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(7);

/// The owner history every offer of these models belongs to.
const HISTORY: CheckpointLineage = CheckpointLineage::new(3);

fn replica() -> ClusterNodeName {
    named("node-3")
}

/// The positions of an ingestor, which its owner keeps copies of on the replica.
fn positions() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: HISTORY.into(),
        domain: domain("shop"),
        state: RuntimeState::KafkaOffset,
        kind: ModelKind::Ingestor,
        identifier: named("orders"),
        unit: Unit::FIRST_INSTANCE,
        branch_key: None,
    }
}

/// One node that offers its copies of the state to the replica, and what the replica makes of
/// them. An answer and an offer reach the other side at once or not at all, in any order beside
/// the ones that set out before.
struct Pair {
    owner: ClusterNodeName,
    /// What the replica answered. Every owner the replica answers shares it.
    answers: StdArc<ReplicaReadinessLedger>,
    /// Whether the schedule the replica installed has it take this owner's offers.
    scheduled: AtomicBool,
    /// What the owner knows of its replica.
    replication: CheckpointReplication,
    /// Whether membership names the owner to the replica.
    owner_is_member: watch::Sender<bool>,
    /// The replica's tasks that tell the owner what it answered.
    telling: TaskTracker,
}

impl Pair {
    fn new(owner: &str, answers: StdArc<ReplicaReadinessLedger>) -> StdArc<Self> {
        StdArc::new(Self {
            owner: named(owner),
            answers,
            scheduled: AtomicBool::new(false),
            replication: CheckpointReplication::new(),
            owner_is_member: watch::channel(true).0,
            telling: TaskTracker::new(),
        })
    }

    fn offers(&self) -> OwnerOffers {
        OwnerOffers::of(&positions(), &self.owner)
    }

    fn takes_offers(&self) -> bool {
        self.scheduled.load(Ordering::SeqCst)
    }

    /// The owner has a newer copy, and offers it to its replica.
    fn offer(self: &StdArc<Self>, revision: u64) {
        if let Some(announcer) = self.replication.offer(revision) {
            self.announce(announcer);
        }
    }

    /// Drives `announcer` as the owner's announcer task does.
    fn announce(self: &StdArc<Self>, mut announcer: Announcer) {
        let pair = self.clone();
        drop(nervix_primitives::task::spawn(async move {
            while let AnnouncerStep::Offer { revision, .. } =
                announcer.next(|| BTreeSet::from([replica()]))
            {
                nervix_primitives::task::yield_now().await;
                pair.hear_offer(revision);
            }
        }));
    }

    /// The replica hears of a copy. It takes it and confirms it, or lets it go and answers.
    fn hear_offer(self: &StdArc<Self>, revision: u64) {
        if self.takes_offers() {
            self.replication.record(&replica(), revision);
            return;
        }
        let telling = self
            .answers
            .offer_let_go(&self.offers(), HISTORY, || self.takes_offers());
        self.tell(telling);
    }

    /// The replica installs a schedule that has it take the owner's offers, or one that does not.
    fn install_schedule(self: &StdArc<Self>, takes_offers: bool) {
        self.scheduled.store(takes_offers, Ordering::SeqCst);
        let telling = self
            .answers
            .take_back(&self.offers(), || self.takes_offers());
        self.tell(telling);
    }

    /// Tells the owner as the replica's node does.
    fn tell(self: &StdArc<Self>, telling: Telling) {
        if telling == Telling::Settled {
            return;
        }
        let pair = self.clone();
        drop(self.telling.spawn(async move {
            pair.answers
                .until_heard(
                    &pair.offers(),
                    |said| pair.send(said),
                    || pair.owner_returned(),
                )
                .await
                .assured("this model ends a send only because its owner left");
        }));
    }

    /// Sends an answer as the interconnect does: it arrives while membership names the owner, and
    /// ends once membership does not.
    async fn send(
        self: &StdArc<Self>,
        said: NumberedAnswer,
    ) -> Result<(), Report<RemoteDispatchError>> {
        nervix_primitives::task::yield_now().await;
        if !*self.owner_is_member.borrow() {
            return Err(Report::new(RemoteDispatchError::TargetLeft {
                target: self.owner.clone(),
            }));
        }
        self.hear_answer(said);
        Ok(())
    }

    /// The owner records what its replica said, and offers its newest copy again to one that
    /// takes offers again.
    fn hear_answer(self: &StdArc<Self>, said: NumberedAnswer) {
        let switch = ReadinessSwitch {
            incarnation: REPLICA_RUN,
            counter: said.number,
        };
        match said.answer.as_remote() {
            nervix_interconnect::ReplicaReadiness::NotReady => {
                self.replication
                    .replica_not_ready(&replica(), switch, || Some(REPLICA_RUN));
            }
            nervix_interconnect::ReplicaReadiness::Ready => {
                if self.replication.replica_ready(&replica(), switch)
                    && let Some(announcer) = self.replication.offer_again(&replica())
                {
                    self.announce(announcer);
                }
            }
        }
    }

    /// Resolves once membership names the owner, at once when it does now.
    async fn owner_returned(&self) {
        self.owner_is_member
            .subscribe()
            .wait_for(|member| *member)
            .await
            .assured("the pair keeps its membership for as long as the model runs");
    }

    /// Resolves once the owner knows that its replica holds `revision`. A replica the owner tells
    /// nothing any more leaves this waiting, which Shuttle reports as a deadlock.
    async fn replica_confirms(&self, revision: u64) {
        self.replication
            .wait_until(|progress| progress.held(&replica()) >= Some(revision))
            .await;
    }

    /// Resolves once the owner heard everything the replica answered so far.
    async fn owner_heard_everything(&self) {
        self.telling.close();
        self.telling.wait().await;
    }

    /// Whether the owner offers copies to its replica, as far as it heard.
    fn owner_offers_to_replica(&self) -> bool {
        !self
            .replication
            .ready_replicas(&BTreeSet::from([replica()]))
            .is_empty()
    }
}

/// The owner offers two copies while its replica installs the schedule that has it take them. The
/// replica may let either go and answer, before, while or after the schedule takes effect. It ends
/// up with the newest copy. An answer whose cause had gone before it was noted, or a "ready" that
/// took its number before the "not ready" it takes back, would leave the owner offering nothing.
fn an_offer_let_go_while_the_schedule_is_installed() {
    shuttle::future::block_on(async {
        let pair = Pair::new("node-1", StdArc::default());
        let installing = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move { pair.install_schedule(true) }
        });
        pair.offer(1);
        nervix_primitives::task::yield_now().await;
        pair.offer(2);
        installing.await.assured(MODEL_TASK_JOINS);
        pair.replica_confirms(2).await;
    });
}

#[test]
fn shuttle_a_replica_that_installs_its_schedule_beside_an_offer_ends_up_with_the_newest_copy() {
    check_interleavings(an_offer_let_go_while_the_schedule_is_installed);
}

/// The replica's schedule comes to name another owner. The replica let an offer of the new one go
/// before that, and the former one's last offer arrives as the schedule takes effect. The replica
/// ends up with the new owner's copy: an answer to the former owner that took the place of the
/// answer to the new one would leave the new one offering nothing.
fn a_former_owners_last_offer_while_the_schedule_is_installed() {
    shuttle::future::block_on(async {
        let answers = StdArc::<ReplicaReadinessLedger>::default();
        let former = Pair::new("node-1", answers.clone());
        let current = Pair::new("node-2", answers);
        former.install_schedule(true);
        let last_offer = nervix_primitives::task::spawn({
            let former = former.clone();
            async move { former.hear_offer(1) }
        });
        current.offer(2);
        nervix_primitives::task::yield_now().await;
        former.install_schedule(false);
        current.install_schedule(true);
        last_offer.await.assured(MODEL_TASK_JOINS);
        current.replica_confirms(2).await;
    });
}

#[test]
fn shuttle_a_former_owners_last_offer_leaves_the_answer_to_the_present_owner_alone() {
    check_interleavings(a_former_owners_last_offer_while_the_schedule_is_installed);
}

/// Membership drops the owner while the replica answers it, and names it again. The replica
/// becomes able to take the owner's offers at the same time. The owner ends up offering its newest
/// copy: an answer that ended with the owner's absence, or that missed the owner's return, would
/// leave it offering nothing.
fn an_owner_away_while_its_replica_becomes_ready() {
    shuttle::future::block_on(async {
        let pair = Pair::new("node-1", StdArc::default());
        pair.offer(1);
        let membership = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move {
                pair.owner_is_member.send_replace(false);
                nervix_primitives::task::yield_now().await;
                pair.owner_is_member.send_replace(true);
            }
        });
        let installing = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move { pair.install_schedule(true) }
        });
        membership.await.assured(MODEL_TASK_JOINS);
        installing.await.assured(MODEL_TASK_JOINS);
        pair.replica_confirms(1).await;
    });
}

#[test]
fn shuttle_an_owner_that_was_away_hears_that_its_replica_takes_offers_again() {
    check_interleavings(an_owner_away_while_its_replica_becomes_ready);
}

/// The replica's schedule names the owner and leaves it out, and names it again or not, while
/// offers arrive beside each change. Several answers follow each other, and one can be noted just
/// as the owner hears the one before. Once nothing tells the owner any more, it goes by what the
/// replica's schedule says last: an answer that found the one before still being told, and that
/// telling ended without it, would leave the owner with the older one.
fn answers_that_follow_each_other(takes_offers_in_the_end: bool) {
    shuttle::future::block_on(async {
        let pair = Pair::new("node-1", StdArc::default());
        let installing = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move {
                pair.install_schedule(true);
                nervix_primitives::task::yield_now().await;
                pair.install_schedule(false);
                if takes_offers_in_the_end {
                    nervix_primitives::task::yield_now().await;
                    pair.install_schedule(true);
                }
            }
        });
        pair.hear_offer(1);
        nervix_primitives::task::yield_now().await;
        pair.hear_offer(1);
        installing.await.assured(MODEL_TASK_JOINS);
        // An offer after the last change has the replica answer once more, if it lets it go.
        pair.hear_offer(1);
        pair.owner_heard_everything().await;
        assert_eq!(
            pair.owner_offers_to_replica(),
            takes_offers_in_the_end,
            "the owner goes by the newest answer of its replica"
        );
    });
}

#[test]
fn shuttle_an_owner_goes_by_the_newest_of_several_answers() {
    check_interleavings(|| answers_that_follow_each_other(true));
}

#[test]
fn shuttle_an_owner_goes_by_a_refusal_that_follows_a_ready() {
    check_interleavings(|| answers_that_follow_each_other(false));
}
