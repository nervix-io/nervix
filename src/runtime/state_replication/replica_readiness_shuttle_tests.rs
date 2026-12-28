//! What a replica answers an owner whose offer it cannot take, while its schedule, further offers,
//! the owner's history and the owner's membership change beside the answer, explored under Shuttle.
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

use nervix_model_harness::shuttle::{check_interleavings, check_random};
use nervix_models::{CheckpointRevision, ClusterNodeIncarnation, ModelKind, SchemaFingerprint};
use nervix_primitives::sync::{StdArc, atomic::AtomicBool, watch};

use super::*;
use crate::runtime::test_fixtures::{domain, named};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The random schedules of a check whose failing order needs a task to stop at one certain step.
/// With the fault each of them looks for put back, one random schedule of about 450 failed.
const NARROW_ORDER_SCHEDULES: usize = 10_000;

/// Explores `model` as every check here does, and then under as many random schedules as an order
/// takes that one schedule of a few hundred meets.
fn check_narrow_order(model: fn()) {
    check_interleavings(model);
    check_random(model, NARROW_ORDER_SCHEDULES);
}

/// The run of the replica's node.
const REPLICA_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(7);

/// The owner history these models begin in.
const HISTORY: CheckpointLineage = CheckpointLineage::new(3);

/// The owner history that begins later, in the model that has one.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(4);

fn replica() -> ClusterNodeName {
    named("node-3")
}

/// The rows of a materialized relay, which its owner keeps copies of on the replica. The replica
/// answers for all branches of the relay at once.
fn rows() -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: HISTORY.into(),
        domain: domain("shop"),
        state: RuntimeState::MaterializedRelay {
            schema: SchemaFingerprint::from_digest([1; 32]),
        },
        kind: ModelKind::Relay,
        identifier: named("latest_orders"),
        unit: Unit::SINGLE,
        branch_key: None,
    }
}

/// What an offer of copy `revision` names, in the history the models begin in.
fn offered(revision: u64) -> CheckpointRevision {
    CheckpointRevision::new(HISTORY, revision)
}

/// One node that offers its copies of one branch's rows to the replica, and what the replica makes
/// of them. An answer and an offer reach the other side at once or not at all, in any order beside
/// the ones that set out before.
struct Pair {
    owner: ClusterNodeName,
    /// What the replica answered. Every owner the replica answers shares it.
    answers: StdArc<ReplicaReadinessLedger>,
    /// Whether the schedule the replica installed has it take this owner's offers.
    scheduled: AtomicBool,
    /// Whether that schedule names [`LATER_HISTORY`] for the owner.
    names_later_history: AtomicBool,
    /// Whether every copy of the history the models begin in arrives damaged.
    copies_arrive_damaged: bool,
    /// What the owner knows of its replica.
    replication: CheckpointReplication,
    /// Whether membership names the owner to the replica.
    owner_is_member: watch::Sender<bool>,
    /// The owner's announcers, and the replica's tasks that tell the owner what it answered.
    tasks: TaskTracker,
}

impl Pair {
    fn new(owner: &str, answers: StdArc<ReplicaReadinessLedger>) -> StdArc<Self> {
        StdArc::new(Self::of(owner, answers, false))
    }

    /// An owner whose schedule names the replica from the start, and of which every copy arrives
    /// damaged until its later history begins.
    fn with_damaged_copies(owner: &str) -> StdArc<Self> {
        let pair = Self::of(owner, StdArc::default(), true);
        pair.scheduled.store(true, Ordering::SeqCst);
        StdArc::new(pair)
    }

    fn of(
        owner: &str,
        answers: StdArc<ReplicaReadinessLedger>,
        copies_arrive_damaged: bool,
    ) -> Self {
        let replication = CheckpointReplication::new();
        replication.set_lineage(HISTORY);
        Self {
            owner: named(owner),
            answers,
            scheduled: AtomicBool::new(false),
            names_later_history: AtomicBool::new(false),
            copies_arrive_damaged,
            replication,
            owner_is_member: watch::channel(true).0,
            tasks: TaskTracker::new(),
        }
    }

    fn offers(&self) -> OwnerOffers {
        OwnerOffers::of(&rows(), &self.owner)
    }

    fn takes_offers(&self) -> bool {
        self.scheduled.load(Ordering::SeqCst)
    }

    /// The history the replica's schedule names for the owner.
    fn named_history(&self) -> CheckpointLineage {
        if self.names_later_history.load(Ordering::SeqCst) {
            LATER_HISTORY
        } else {
            HISTORY
        }
    }

    /// The owner has a newer copy, and offers it to its replica.
    fn offer(self: &StdArc<Self>, revision: u64) {
        for announcer in self
            .replication
            .offer(revision, || BTreeSet::from([replica()]))
        {
            self.announce(announcer);
        }
    }

    /// Drives `announcer` as the owner's announcer task does.
    fn announce(self: &StdArc<Self>, mut announcer: Announcer) {
        let history = announcer
            .lineage()
            .assured("an owner of these models is in a history from the start");
        let pair = self.clone();
        drop(self.tasks.spawn(async move {
            while let AnnouncerStep::Offer { revision } = announcer.next(|| true) {
                nervix_primitives::task::yield_now().await;
                pair.hear_offer(CheckpointRevision::new(history, revision));
                announcer.delivered();
            }
        }));
    }

    /// The replica hears of the copy `offered` names. It lets it go and answers, or it fetches it.
    /// A copy that arrives whole is confirmed, and one that arrives damaged is refused for good.
    fn hear_offer(self: &StdArc<Self>, offered: CheckpointRevision) {
        if !self.takes_offers() {
            let telling = self
                .answers
                .offer_let_go(&self.offers(), offered.lineage, || self.takes_offers());
            self.tell(telling);
            return;
        }
        if self.copies_arrive_damaged && offered.lineage == HISTORY {
            let telling = self
                .answers
                .refuse_for_good(&self.offers(), offered.lineage, || self.named_history());
            self.tell(telling);
            return;
        }
        self.replication.record_in_line(&replica(), offered);
    }

    /// The replica installs a schedule that has it take the owner's offers, or one that does not.
    fn install_schedule(self: &StdArc<Self>, takes_offers: bool) {
        self.scheduled.store(takes_offers, Ordering::SeqCst);
        self.look_at_answer_again();
    }

    /// The replica installs a schedule that names [`LATER_HISTORY`] for the owner and changes
    /// nothing else.
    fn install_later_history(self: &StdArc<Self>) {
        self.names_later_history.store(true, Ordering::SeqCst);
        self.look_at_answer_again();
    }

    /// The replica takes back what it answered the owner, when it takes the offers by now.
    fn look_at_answer_again(self: &StdArc<Self>) {
        let telling = self.answers.take_back(&self.offers(), || {
            if !self.takes_offers() {
                return None;
            }
            Some(self.named_history())
        });
        self.tell(telling);
    }

    /// Tells the owner as the replica's node does.
    fn tell(self: &StdArc<Self>, telling: Telling) {
        if telling == Telling::Settled {
            return;
        }
        let pair = self.clone();
        drop(self.tasks.spawn(async move {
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

    /// Resolves once the owner has nothing to offer and the replica has nothing to tell it. A task
    /// that starts another one starts it before it ends itself, so nothing sets out afterwards.
    async fn settles(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Once everything has settled, the replica holds `revision`, the owner's newest copy.
    async fn replica_ends_up_with(&self, revision: u64) {
        self.settles().await;
        assert_eq!(
            self.replication
                .with_progress(|progress| progress.held(&replica())),
            Some(revision),
            "an owner offers its newest copy to a replica that takes its offers"
        );
        assert!(
            self.owner_offers_to_replica(),
            "no refusal whose cause is gone stands with the owner"
        );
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
/// up with the newest copy. An answer whose cause had gone before it was noted would leave the
/// owner offering nothing.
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
        pair.replica_ends_up_with(2).await;
    });
}

#[test]
fn shuttle_a_replica_that_installs_its_schedule_beside_an_offer_ends_up_with_the_newest_copy() {
    check_narrow_order(an_offer_let_go_while_the_schedule_is_installed);
}

/// The owner offers copies of two branches at once, and its replica installs the schedule that has
/// it take them while it lets the second one go. The replica answers for the whole relay, so both
/// offers are answered with one note. Once nothing tells the owner any more, it offers copies to
/// the replica. A "ready" that took its number before the refusal it takes back would come second
/// and count for nothing.
fn two_offers_let_go_at_once_while_the_schedule_is_installed() {
    shuttle::future::block_on(async {
        let pair = Pair::new("node-1", StdArc::default());
        let second_offer = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move { pair.hear_offer(offered(1)) }
        });
        pair.hear_offer(offered(1));
        pair.install_schedule(true);
        second_offer.await.assured(MODEL_TASK_JOINS);
        pair.settles().await;
        assert!(
            pair.owner_offers_to_replica(),
            "the owner goes by the newest of two answers given at once"
        );
    });
}

#[test]
fn shuttle_an_owner_goes_by_the_newest_of_two_answers_given_at_once() {
    check_narrow_order(two_offers_let_go_at_once_while_the_schedule_is_installed);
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
            async move { former.hear_offer(offered(1)) }
        });
        current.offer(2);
        nervix_primitives::task::yield_now().await;
        former.install_schedule(false);
        current.install_schedule(true);
        last_offer.await.assured(MODEL_TASK_JOINS);
        former.settles().await;
        current.replica_ends_up_with(2).await;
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
        pair.replica_ends_up_with(1).await;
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
        pair.hear_offer(offered(1));
        nervix_primitives::task::yield_now().await;
        pair.hear_offer(offered(1));
        installing.await.assured(MODEL_TASK_JOINS);
        // An offer after the last change has the replica answer once more, if it lets it go.
        pair.hear_offer(offered(1));
        pair.settles().await;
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

/// The replica refuses every copy of the owner's history for good, because each arrives damaged.
/// Meanwhile the owner goes on into a later history without a new run, and the replica installs the
/// schedule that names it. The replica ends up with the owner's copy of the later history: a
/// refusal that outlived the history it is about, or that was noted after the replica had looked at
/// its answers for the later one, would leave the owner offering nothing.
///
/// Only the copies of a branch's state are refused for good. The ledger does not look at the kind
/// of state, so the relay of these models stands in for a graph node with such branches.
fn copies_arrive_damaged_as_a_later_history_begins() {
    shuttle::future::block_on(async {
        let pair = Pair::with_damaged_copies("node-1");
        pair.offer(1);
        let installing = nervix_primitives::task::spawn({
            let pair = pair.clone();
            async move { pair.install_later_history() }
        });
        nervix_primitives::task::yield_now().await;
        pair.replication.set_lineage(LATER_HISTORY);
        pair.offer(2);
        installing.await.assured(MODEL_TASK_JOINS);
        pair.replica_ends_up_with(2).await;
    });
}

#[test]
fn shuttle_a_refusal_for_good_ends_as_its_owner_goes_on_into_a_later_history() {
    check_interleavings(copies_arrive_damaged_as_a_later_history_begins);
}
