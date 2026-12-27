use std::{collections::BTreeSet, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
};
use nervix_primitives::sync::Arc;

use super::{Announcer, AnnouncerStep, CheckpointReplication, ReadinessSwitch};

/// How long an async test waits for a wake-up it expects before failing instead of hanging.
const WAKE_BOUND: Duration = Duration::from_secs(10);

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test node names satisfy the cluster-node grammar")
}

fn nodes(names: &[&str]) -> BTreeSet<ClusterNodeName> {
    names.iter().map(|name| node(name)).collect()
}

fn switch(incarnation: u64, counter: u64) -> ReadinessSwitch {
    ReadinessSwitch {
        incarnation: ClusterNodeIncarnation::new(incarnation),
        counter,
    }
}

/// A member list that names `run` as the replica's run.
fn live(run: u64) -> impl FnOnce() -> Option<ClusterNodeIncarnation> {
    move || Some(ClusterNodeIncarnation::new(run))
}

fn offered(revision: u64, lagging: &[&str]) -> AnnouncerStep {
    AnnouncerStep::Offer {
        revision,
        lagging: nodes(lagging),
    }
}

#[test]
fn a_new_owner_history_discards_high_old_progress_and_late_acknowledgements() {
    let replication = CheckpointReplication::new();
    let replica = node("node-2");
    let former = CheckpointLineage::new(10);
    let current = CheckpointLineage::new(11);
    replication.set_lineage(former);
    replication.record_in_line(&replica, CheckpointRevision::new(former, 50));
    assert_eq!(
        replication.with_progress(|progress| progress.held(&replica)),
        Some(50)
    );
    let former_announcer = replication
        .offer(50)
        .assured("the former owner has an offer in flight");

    replication.set_lineage(current);
    replication.record_in_line(&replica, CheckpointRevision::new(former, 51));
    assert_eq!(
        replication.with_progress(|progress| progress.held(&replica)),
        None
    );
    let mut announcer = replication
        .offer(2)
        .assured("the new owner can offer its lower number");
    drop(former_announcer);
    assert_eq!(announcer.lineage(), Some(current));
    assert_eq!(
        announcer.next(|| nodes(&["node-2"])),
        offered(2, &["node-2"])
    );
    replication.record_in_line(&replica, CheckpointRevision::new(current, 2));
    assert_eq!(
        replication.with_progress(|progress| progress.held(&replica)),
        Some(2)
    );
}

/// The installation of an owner history and the publication of a state that carries one can reach a
/// replication in either order, so an earlier history can arrive last.
#[test]
fn an_earlier_owner_history_leaves_the_later_ones_offers_and_progress_in_place() {
    let replication = CheckpointReplication::new();
    let later = CheckpointLineage::new(11);
    replication.set_lineage(later);
    replication.record_in_line(&node("node-3"), CheckpointRevision::new(later, 2));
    let mut announcer = replication
        .offer(2)
        .assured("nothing was offered in the later history yet");

    replication.set_lineage(CheckpointLineage::new(10));

    assert_eq!(
        replication.with_progress(|progress| progress.held(&node("node-3"))),
        Some(2)
    );
    assert_eq!(
        announcer.next(|| nodes(&["node-2", "node-3"])),
        offered(2, &["node-2"])
    );
}

#[test]
fn one_announcer_offers_the_newest_revision_to_the_replicas_that_lack_it() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    let mut announcer = replication
        .offer(3)
        .assured("an idle replication starts an announcer");
    assert!(
        replication.offer(2).is_none(),
        "a second offer joins the running announcer"
    );
    assert_eq!(
        announcer.next(|| replicas.clone()),
        offered(3, &["node-2", "node-3"])
    );

    replication.record(&node("node-2"), 3);
    assert!(replication.offer(5).is_none());
    assert_eq!(
        announcer.next(|| replicas.clone()),
        offered(5, &["node-2", "node-3"]),
        "a newer offer raises what the running announcer offers"
    );

    replication.record(&node("node-2"), 5);
    replication.record(&node("node-3"), 7);
    assert_eq!(announcer.next(|| replicas.clone()), AnnouncerStep::Finished);
}

#[test]
fn a_revision_is_offered_to_each_replica_once() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    let mut announcer = replication
        .offer(3)
        .assured("an idle replication starts an announcer");
    assert_eq!(
        announcer.next(|| replicas.clone()),
        offered(3, &["node-2", "node-3"])
    );
    assert_eq!(
        announcer.next(|| replicas.clone()),
        AnnouncerStep::Finished,
        "nothing offers a revision again to a replica it was offered to"
    );
    let mut next = replication
        .offer(4)
        .assured("an offer after the announcement ended starts another announcer");
    assert_eq!(
        next.next(|| replicas.clone()),
        offered(4, &["node-2", "node-3"])
    );
}

#[test]
fn a_replica_that_is_not_ready_is_offered_nothing_until_it_is_ready_again() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(7));
    let mut announcer = replication
        .offer(3)
        .assured("an idle replication starts an announcer");
    assert_eq!(announcer.next(|| replicas.clone()), offered(3, &["node-3"]));
    assert_eq!(announcer.next(|| replicas.clone()), AnnouncerStep::Finished);
    assert_eq!(
        replication.ready_replicas(&replicas),
        nodes(&["node-3"]),
        "a replica that said it is not ready does not take offers"
    );

    assert!(replication.replica_ready(&node("node-2"), switch(7, 2)));
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("a replica ready again is offered the newest revision");
    assert_eq!(resumed.next(|| replicas.clone()), offered(3, &["node-2"]));
    assert_eq!(resumed.next(|| replicas.clone()), AnnouncerStep::Finished);
}

#[test]
fn a_late_switch_never_overrides_a_newer_one() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut announcer = replication
        .offer(1)
        .assured("an idle replication starts an announcer");
    assert_eq!(announcer.next(|| replicas.clone()), offered(1, &["node-2"]));
    assert_eq!(announcer.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(announcer);
    assert!(replication.replica_ready(&node("node-2"), switch(7, 5)));
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("a replica ready again is offered the newest revision");
    replication.replica_not_ready(&node("node-2"), switch(7, 4), live(7));
    assert_eq!(
        resumed.next(|| replicas.clone()),
        offered(1, &["node-2"]),
        "the older not-ready switch arrived late and changed nothing"
    );
    drop(resumed);
    replication.replica_not_ready(&node("node-2"), switch(8, 1), live(8));
    assert!(
        replication.ready_replicas(&replicas).is_empty(),
        "a switch of the replica's next run replaces every switch of the run before"
    );
    assert!(
        !replication.replica_ready(&node("node-2"), switch(8, 1)),
        "a switch counts once"
    );
}

/// A refusal of a run that ended is never taken back, so the owner counts one only while the member
/// list names the run that made it.
#[test]
fn a_refusal_counts_only_from_the_run_the_member_list_names() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(8));
    assert_eq!(
        replication.ready_replicas(&replicas),
        replicas,
        "the run that refused has ended"
    );
    replication.replica_not_ready(&node("node-2"), switch(7, 2), || None);
    assert_eq!(
        replication.ready_replicas(&replicas),
        replicas,
        "a replica that left the member list may have ended"
    );
    replication.replica_not_ready(&node("node-2"), switch(7, 3), live(7));
    assert!(replication.ready_replicas(&replicas).is_empty());
}

#[test]
fn a_replicas_next_run_takes_offers_whatever_the_one_before_refused() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(7));
    let mut refused = replication
        .offer(3)
        .assured("an idle replication starts an announcer");
    assert_eq!(refused.next(|| replicas.clone()), AnnouncerStep::Finished);
    assert!(
        !replication.replica_runs(&node("node-2"), ClusterNodeIncarnation::new(7)),
        "the run that refused still runs"
    );
    assert!(replication.ready_replicas(&replicas).is_empty());

    assert!(
        replication.replica_runs(&node("node-2"), ClusterNodeIncarnation::new(8)),
        "the next run ends the refusal"
    );
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("a replica whose refusal ended is offered the newest revision");
    assert_eq!(resumed.next(|| replicas.clone()), offered(3, &["node-2"]));
    assert!(
        !replication.replica_runs(&node("node-2"), ClusterNodeIncarnation::new(9)),
        "a run that refused nothing ends no refusal"
    );
}

/// A replica's node runs anew twice in a row, and its last run takes a refusal back before the
/// member list names even the run before it. The refusal arrives once more after the list has caught
/// up, and it stays taken back.
#[test]
fn a_refusal_taken_back_before_its_run_is_listed_stays_taken_back() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(7));
    assert!(replication.replica_ready(&node("node-2"), switch(9, 2)));

    assert!(!replication.replica_runs(&node("node-2"), ClusterNodeIncarnation::new(8)));
    assert!(!replication.replica_runs(&node("node-2"), ClusterNodeIncarnation::new(9)));
    replication.replica_not_ready(&node("node-2"), switch(9, 1), live(9));
    assert_eq!(
        replication.ready_replicas(&replicas),
        replicas,
        "the replica said that it takes offers after it refused them"
    );
}

/// What a replica said is about the replica, not about the history its owner publishes: it goes on
/// refusing in a later one, and a switch it overtook before the change stays overtaken.
#[test]
fn what_a_replica_said_goes_on_in_a_later_owner_history() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    replication.set_lineage(CheckpointLineage::new(1));
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(7));
    assert!(replication.replica_ready(&node("node-3"), switch(9, 2)));

    replication.set_lineage(CheckpointLineage::new(2));
    replication.replica_not_ready(&node("node-3"), switch(9, 1), live(9));

    assert_eq!(replication.ready_replicas(&replicas), nodes(&["node-3"]));
    let mut announcer = replication
        .offer(1)
        .assured("nothing was offered in the later history yet");
    assert_eq!(announcer.next(|| replicas.clone()), offered(1, &["node-3"]));
}

#[test]
fn a_continuing_owner_history_reoffers_the_newest_revision_and_keeps_it_for_ready_replicas() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    let former = CheckpointLineage::new(10);
    let later = CheckpointLineage::new(11);
    replication.set_lineage(former);
    replication.replica_not_ready(&node("node-3"), switch(7, 1), live(7));
    let mut former_announcer = replication
        .offer(5)
        .assured("an idle replication starts an announcer");
    assert_eq!(
        former_announcer.next(|| replicas.clone()),
        offered(5, &["node-2"])
    );
    replication.record_in_line(&node("node-2"), CheckpointRevision::new(former, 5));

    let mut continued = replication
        .continue_lineage(later, None)
        .assured("a continuing owner re-offers its newest revision in the later history");
    assert_eq!(continued.lineage(), Some(later));
    assert_eq!(
        former_announcer.next(|| replicas.clone()),
        AnnouncerStep::Finished,
        "an announcer from the earlier history ends once the later history begins"
    );
    assert_eq!(
        replication.with_progress(|progress| progress.held(&node("node-2"))),
        None,
        "confirmations of the earlier history do not count in the later one"
    );
    assert_eq!(
        continued.next(|| replicas.clone()),
        offered(5, &["node-2"]),
        "ready replicas are offered the newest revision once in the later history"
    );
    assert_eq!(continued.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(continued);

    assert!(replication.replica_ready(&node("node-3"), switch(7, 2)));
    let mut resumed = replication
        .offer_again(&node("node-3"))
        .assured("a replica ready again after the change is offered the newest revision");
    assert_eq!(resumed.lineage(), Some(later));
    assert_eq!(resumed.next(|| replicas.clone()), offered(5, &["node-3"]));
    assert_eq!(resumed.next(|| replicas.clone()), AnnouncerStep::Finished);
}

#[test]
fn a_continuing_owner_history_offers_a_held_revision_and_ignores_earlier_or_empty_ones() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let first = CheckpointLineage::new(10);
    let second = CheckpointLineage::new(11);
    let third = CheckpointLineage::new(12);
    replication.set_lineage(first);

    assert!(
        replication.continue_lineage(second, None).is_none(),
        "a state that neither offered nor holds a revision offers nothing"
    );
    assert!(
        replication.offer_again(&node("node-2")).is_none(),
        "nothing is on record to offer again"
    );

    let mut held = replication
        .continue_lineage(third, Some(4))
        .assured("a continuing owner offers a held revision that had not been offered yet");
    assert_eq!(held.lineage(), Some(third));
    assert_eq!(held.next(|| replicas.clone()), offered(4, &["node-2"]));
    assert!(
        replication.continue_lineage(second, Some(9)).is_none(),
        "an earlier continuing history changes nothing"
    );
    assert!(
        replication.continue_lineage(third, Some(9)).is_none(),
        "the same history changes nothing"
    );
    assert_eq!(held.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(held);

    // Starting anew (`set_lineage`) discards `newest` so an earlier revision is never offered.
    replication.set_lineage(CheckpointLineage::new(13));
    assert!(
        replication.offer_again(&node("node-2")).is_none(),
        "a state starting anew in a later history never offers an earlier revision"
    );
}

#[test]
fn a_ready_replica_that_holds_the_newest_revision_is_offered_nothing() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut announcer = replication
        .offer(2)
        .assured("an idle replication starts an announcer");
    replication.record(&node("node-2"), 2);
    assert_eq!(announcer.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(announcer);
    assert!(replication.replica_ready(&node("node-2"), switch(1, 1)));
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("offering again starts an announcer");
    assert_eq!(resumed.next(|| replicas.clone()), AnnouncerStep::Finished);
}

#[test]
fn a_replica_whose_offer_ended_undelivered_is_offered_the_newest_revision_again() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut announcer = replication
        .offer(3)
        .assured("an idle replication starts an announcer");
    assert_eq!(announcer.next(|| replicas.clone()), offered(3, &["node-2"]));
    assert_eq!(announcer.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(announcer);
    let mut again = replication
        .offer_again(&node("node-2"))
        .assured("a replica offered again starts an announcer");
    assert_eq!(
        again.next(|| replicas.clone()),
        offered(3, &["node-2"]),
        "the replica whose link returned is offered the newest revision once more"
    );
    assert_eq!(again.next(|| replicas.clone()), AnnouncerStep::Finished);
    drop(again);

    replication.replica_not_ready(&node("node-2"), switch(1, 1), live(1));
    let mut declined = replication
        .offer_again(&node("node-2"))
        .assured("offering again starts an announcer");
    assert_eq!(
        declined.next(|| replicas.clone()),
        AnnouncerStep::Finished,
        "a replica that said it is not ready is offered nothing"
    );
}

#[test]
fn an_offer_after_the_announcement_ended_starts_another_announcer() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut first = replication
        .offer(1)
        .assured("an idle replication starts an announcer");
    replication.record(&node("node-2"), 1);
    assert_eq!(first.next(|| replicas.clone()), AnnouncerStep::Finished);

    let mut second = replication
        .offer(2)
        .assured("an offer after the announcement ended starts another announcer");
    assert_eq!(second.next(|| replicas.clone()), offered(2, &["node-2"]));
    drop(first);
    assert!(
        replication.offer(3).is_none(),
        "dropping a finished announcer leaves its successor's announcement in place"
    );
    assert_eq!(second.next(|| replicas.clone()), offered(3, &["node-2"]));
}

#[test]
fn a_placement_without_replicas_ends_its_announcement_at_once() {
    let replication = CheckpointReplication::new();
    let mut announcer = replication
        .offer(4)
        .assured("an idle replication starts an announcer");
    assert_eq!(announcer.next(BTreeSet::new), AnnouncerStep::Finished);
    assert!(replication.offer(4).is_some());
}

#[test]
fn a_cancelled_announcer_hands_its_announcement_back() {
    let replication = CheckpointReplication::new();
    let announcer = replication
        .offer(1)
        .assured("an idle replication starts an announcer");
    drop(announcer);
    let mut successor = replication
        .offer(2)
        .assured("an announcement handed back starts another announcer");
    assert_eq!(
        successor.next(|| nodes(&["node-2"])),
        offered(2, &["node-2"])
    );
}

#[test]
fn a_retired_replication_offers_nothing_and_ends_its_announcer() {
    let replication = CheckpointReplication::new();
    let mut announcer = replication
        .offer(1)
        .assured("an idle replication starts an announcer");
    drop(replication);
    assert_eq!(
        announcer.next(|| nodes(&["node-2"])),
        AnnouncerStep::Finished,
        "an announcer of a state that is gone must stop offering it"
    );
}

#[nervix_primitives::test]
async fn a_wait_completes_on_the_report_that_satisfies_it() {
    let replication = Arc::new(CheckpointReplication::new());
    let replica = node("node-2");
    let waiting = nervix_primitives::task::spawn({
        let replication = replication.clone();
        let replica = replica.clone();
        async move {
            replication
                .wait_until(|progress| progress.holds(&replica, 3))
                .await;
        }
    });
    replication.record(&replica, 2);
    nervix_primitives::task::yield_now().await;
    replication.record(&replica, 3);
    nervix_primitives::time::timeout(WAKE_BOUND, waiting)
        .await
        .assured("the report that satisfied the wait wakes it")
        .assured("the waiting task does not panic");
}

/// A task beside the replicated state waits for the replicas through a handle of its own. Every
/// report wakes it, and so does a later owner history, in which nothing the replicas reported
/// before counts.
#[nervix_primitives::test]
async fn a_task_beside_the_state_hears_every_report_and_a_later_owner_history() {
    let replication = CheckpointReplication::new();
    let history = CheckpointLineage::new(3);
    replication.set_lineage(history);
    let replicas = nodes(&["node-2", "node-3"]);
    let confirmations = replication.confirmations();
    assert!(
        confirmations.cover(&BTreeSet::new(), 4),
        "nobody has to report for a state without replicas"
    );

    for (replica, revision) in [("node-2", 4), ("node-3", 5)] {
        let mut changed = std::pin::pin!(confirmations.changed().notified());
        changed.as_mut().enable();
        assert!(
            !confirmations.cover(&replicas, 4),
            "every replica has to report"
        );
        replication.record_in_line(&node(replica), CheckpointRevision::new(history, revision));
        nervix_primitives::time::timeout(WAKE_BOUND, changed)
            .await
            .assured("a report wakes the task");
    }
    assert!(confirmations.cover(&replicas, 4));
    assert!(!confirmations.cover(&replicas, 5));

    let mut changed = std::pin::pin!(confirmations.changed().notified());
    changed.as_mut().enable();
    replication.set_lineage(CheckpointLineage::new(4));
    nervix_primitives::time::timeout(WAKE_BOUND, changed)
        .await
        .assured("a later owner history wakes the task");
    assert!(!confirmations.cover(&replicas, 4));
}

/// The owner of a state lets go of it while a task still waits for the replicas, and what the state
/// does as it ends must not wait for that task.
#[test]
fn a_task_that_waits_beside_a_state_does_not_keep_the_state() {
    let replication = CheckpointReplication::new();
    let mut announcer = replication
        .offer(1)
        .assured("an idle replication starts an announcer");
    let confirmations = replication.confirmations();
    drop(replication);
    assert_eq!(
        announcer.next(|| nodes(&["node-2"])),
        AnnouncerStep::Finished,
        "the state is gone although a task still waits beside it"
    );
    assert!(!confirmations.cover(&nodes(&["node-2"]), 1));
}

#[nervix_primitives::test]
async fn an_announcement_while_nothing_waits_wakes_the_next_wait() {
    let replication = CheckpointReplication::new();
    replication.announced();
    nervix_primitives::time::timeout(WAKE_BOUND, replication.next_announcement())
        .await
        .assured("an announcement that arrived while nothing waited is kept for the next wait");
}

/// The replicas the property draws from: few enough that sequences repeat reports and assign
/// every subset of them.
const PROPERTY_REPLICAS: usize = 4;
/// The revisions the property draws from.
const PROPERTY_REVISIONS: u8 = 16;

/// One step of the property's sequence.
#[derive(Debug, Clone, Copy)]
enum Operation {
    /// A replica reports holding a revision.
    Report { replica: usize, revision: u64 },
    /// The owner offers a revision.
    Offer { revision: u64 },
    /// The running announcer steps while the replicas `assigned` names are the placement's.
    Step { assigned: u8 },
    /// The task driving the running announcer is cancelled.
    Cancel,
    /// The replicated state goes away.
    Retire,
    /// A replica says, with a switch, that it takes offers again.
    Ready { replica: usize, switch: (u64, u64) },
    /// A replica says, with a switch, that it cannot take offers.
    NotReady { replica: usize, switch: (u64, u64) },
    /// The member list names a run of a replica, or no longer names one.
    Listed { replica: usize, run: Option<u64> },
    /// The owner goes on in a later committed history.
    History,
}

impl Operation {
    /// Decode the operations in `bytes`, three bytes each; a trailing partial operation is ignored.
    fn decode(bytes: &[u8]) -> Vec<Self> {
        let mut operations = Vec::new();
        let (whole_operations, _trailing_partial) = bytes.as_chunks::<3>();
        for chunk in whole_operations {
            let replica = usize::from(chunk[1]) % PROPERTY_REPLICAS;
            // Two runs of each replica, each numbering its switches from a small range, so late
            // and repeated switches occur.
            let switch = (u64::from(chunk[2] >> 7), u64::from(chunk[2] % 8));
            let operation = match chunk[0] % 12 {
                0..=2 => Self::Report {
                    replica,
                    revision: u64::from(chunk[2] % PROPERTY_REVISIONS),
                },
                3 | 4 => Self::Offer {
                    revision: u64::from(chunk[1] % PROPERTY_REVISIONS),
                },
                5 => Self::Step {
                    assigned: chunk[1] % 16,
                },
                6 => Self::Cancel,
                7 => Self::Retire,
                8 => Self::Ready { replica, switch },
                9 => Self::NotReady { replica, switch },
                10 => Self::Listed {
                    replica,
                    run: match chunk[2] % 3 {
                        0 => None,
                        1 => Some(0),
                        _ => Some(1),
                    },
                },
                _ => Self::History,
            };
            operations.push(operation);
        }
        operations
    }
}

/// The announcement the property expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExpectedAnnouncement {
    Idle,
    Offering(u64),
    Retired,
}

/// What the property expects the owner to know of one replica beside its progress.
#[derive(Debug, Clone, Copy, Default)]
struct ExpectedReplica {
    /// The highest revision the replica reported.
    held: Option<u64>,
    /// The replica's newest switch, `(run, number, ready)`.
    said: Option<(u64, u64, bool)>,
    /// The run the member list names as the replica's.
    live: Option<u64>,
    /// The newest revision offered to the replica since it last said it is ready.
    offered: Option<u64>,
}

impl ExpectedReplica {
    fn is_ready(&self) -> bool {
        match self.said {
            Some((_, _, ready)) => ready,
            None => true,
        }
    }

    /// Whether `switch` replaces the replica's newest switch.
    fn superseded_by(&self, switch: (u64, u64)) -> bool {
        match self.said {
            Some((run, number, _)) => run != switch.0 || switch.1 > number,
            None => true,
        }
    }
}

/// One placement's replication driven through a sequence, beside what the property expects of it.
struct ReplicationProperty {
    replicas: [ClusterNodeName; PROPERTY_REPLICAS],
    /// The replication under test, until the replicated state goes away.
    production: Option<CheckpointReplication>,
    /// The announcer the property drives, while one runs.
    announcer: Option<Announcer>,
    expected: [ExpectedReplica; PROPERTY_REPLICAS],
    /// The newest revision the owner offered in its current history.
    newest: Option<u64>,
    /// How many committed histories the owner went through.
    histories: u64,
    announcement: ExpectedAnnouncement,
    /// How many replicas of each assignment held each revision after the previous step.
    holding: Vec<usize>,
}

impl ReplicationProperty {
    fn new() -> Self {
        let mut property = Self {
            replicas: [
                node("node-1"),
                node("node-2"),
                node("node-3"),
                node("node-4"),
            ],
            production: Some(CheckpointReplication::new()),
            announcer: None,
            expected: [ExpectedReplica::default(); PROPERTY_REPLICAS],
            newest: None,
            histories: 0,
            announcement: ExpectedAnnouncement::Idle,
            holding: Vec::new(),
        };
        property.holding = property.holding_counts();
        property
    }

    fn run(&mut self, operations: Vec<Operation>) {
        for operation in operations {
            match operation {
                Operation::Report { replica, revision } => self.report(replica, revision),
                Operation::Offer { revision } => self.offer(revision),
                Operation::Step { assigned } => self.step(assigned),
                Operation::Cancel => self.cancel(),
                Operation::Retire => self.retire(),
                Operation::Ready { replica, switch } => self.ready(replica, switch),
                Operation::NotReady { replica, switch } => self.not_ready(replica, switch),
                Operation::Listed { replica, run } => self.listed(replica, run),
                Operation::History => self.history(),
            }
            self.check();
        }
    }

    /// The replicas the bits of `assigned` name.
    fn assignment(&self, assigned: u8) -> BTreeSet<ClusterNodeName> {
        let mut replicas = BTreeSet::new();
        for (index, replica) in self.replicas.iter().enumerate() {
            if assigned & (1 << index) != 0 {
                replicas.insert(replica.clone());
            }
        }
        replicas
    }

    fn report(&mut self, replica: usize, revision: u64) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        production.record(&self.replicas[replica], revision);
        let raised = match self.expected[replica].held {
            Some(held) => held.max(revision),
            None => revision,
        };
        self.expected[replica].held = Some(raised);
    }

    /// Record that the owner announces `revision`, and check whether `started` started an
    /// announcer as expected.
    fn expect_announcement(&mut self, revision: u64, started: Option<Announcer>) {
        self.newest = Some(match self.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        });
        match self.announcement {
            ExpectedAnnouncement::Idle => {
                assert!(
                    self.announcer.is_none(),
                    "an idle announcement has no announcer"
                );
                assert!(
                    started.is_some(),
                    "an offer to an idle replication starts an announcer"
                );
                self.announcer = started;
                self.announcement = ExpectedAnnouncement::Offering(revision);
            }
            ExpectedAnnouncement::Offering(offered) => {
                assert!(
                    started.is_none(),
                    "an offer joins the running announcer instead of starting a second one"
                );
                self.announcement = ExpectedAnnouncement::Offering(offered.max(revision));
            }
            ExpectedAnnouncement::Retired => {
                panic!("the property only offers while the replicated state lives");
            }
        }
    }

    fn offer(&mut self, revision: u64) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let started = production.offer(revision);
        self.expect_announcement(revision, started);
    }

    fn ready(&mut self, replica: usize, switch: (u64, u64)) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let counts = production.replica_ready(
            &self.replicas[replica],
            ReadinessSwitch {
                incarnation: ClusterNodeIncarnation::new(switch.0),
                counter: switch.1,
            },
        );
        let expected = &mut self.expected[replica];
        assert_eq!(
            counts,
            expected.superseded_by(switch),
            "a late switch changes nothing"
        );
        if !counts {
            return;
        }
        expected.said = Some((switch.0, switch.1, true));
        expected.offered = None;
        let started = production.offer_again(&self.replicas[replica]);
        let Some(newest) = self.newest else {
            assert!(
                started.is_none(),
                "a replica of a placement that offered nothing is offered nothing"
            );
            return;
        };
        self.expect_announcement(newest, started);
    }

    fn not_ready(&mut self, replica: usize, switch: (u64, u64)) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let expected = &mut self.expected[replica];
        production.replica_not_ready(
            &self.replicas[replica],
            ReadinessSwitch {
                incarnation: ClusterNodeIncarnation::new(switch.0),
                counter: switch.1,
            },
            || expected.live.map(ClusterNodeIncarnation::new),
        );
        if expected.live == Some(switch.0) && expected.superseded_by(switch) {
            expected.said = Some((switch.0, switch.1, false));
        }
    }

    /// The member list changes what it names as the replica's run, and the owner acts on a run it
    /// names: it offers the newest revision to a replica whose refusal ended with an earlier one.
    fn listed(&mut self, replica: usize, run: Option<u64>) {
        let expected = &mut self.expected[replica];
        expected.live = run;
        let Some(run) = run else {
            return;
        };
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let ended =
            production.replica_runs(&self.replicas[replica], ClusterNodeIncarnation::new(run));
        let refused_elsewhere =
            matches!(expected.said, Some((said_in, _, false)) if said_in != run);
        if refused_elsewhere {
            expected.said = None;
        }
        assert_eq!(
            ended, refused_elsewhere,
            "a run the member list names ends exactly a refusal of another one"
        );
        if !ended {
            return;
        }
        expected.offered = None;
        let started = production.offer_again(&self.replicas[replica]);
        let Some(newest) = self.newest else {
            assert!(
                started.is_none(),
                "a replica of a placement that offered nothing is offered nothing"
            );
            return;
        };
        self.expect_announcement(newest, started);
    }

    /// The owner goes on in a later history: progress and offers begin anew, the announcer of the
    /// history before ends, and what each replica said goes on.
    fn history(&mut self) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        self.histories += 1;
        production.set_lineage(CheckpointLineage::new(self.histories));
        for expected in &mut self.expected {
            expected.held = None;
            expected.offered = None;
        }
        self.newest = None;
        self.announcement = ExpectedAnnouncement::Idle;
        let all = self.assignment(0b1111);
        if let Some(mut former) = self.announcer.take() {
            assert_eq!(
                former.next(|| all.clone()),
                AnnouncerStep::Finished,
                "an announcer offers nothing in a later history"
            );
        }
        self.holding = self.holding_counts();
    }

    fn step(&mut self, assigned: u8) {
        let replicas = self.assignment(assigned);
        let Some(announcer) = self.announcer.as_mut() else {
            return;
        };
        let step = announcer.next(|| replicas.clone());
        let expected = match self.announcement {
            ExpectedAnnouncement::Offering(revision) => {
                let mut lagging = BTreeSet::new();
                for (index, replica) in self.replicas.iter().enumerate() {
                    let state = &mut self.expected[index];
                    let holds = state.held.is_some_and(|held| held >= revision);
                    let offered = state.offered.is_some_and(|offered| offered >= revision);
                    if replicas.contains(replica) && !holds && state.is_ready() && !offered {
                        state.offered = Some(revision);
                        lagging.insert(replica.clone());
                    }
                }
                if lagging.is_empty() {
                    AnnouncerStep::Finished
                } else {
                    AnnouncerStep::Offer { revision, lagging }
                }
            }
            ExpectedAnnouncement::Retired => AnnouncerStep::Finished,
            ExpectedAnnouncement::Idle => {
                panic!("an announcer only runs while its announcement is offered or retired")
            }
        };
        assert_eq!(step, expected);
        if step == AnnouncerStep::Finished {
            self.announcer = None;
            if self.announcement != ExpectedAnnouncement::Retired {
                self.announcement = ExpectedAnnouncement::Idle;
            }
        }
    }

    fn cancel(&mut self) {
        if self.announcer.take().is_none() {
            return;
        }
        if let ExpectedAnnouncement::Offering(_) = self.announcement {
            self.announcement = ExpectedAnnouncement::Idle;
        }
    }

    fn retire(&mut self) {
        if self.production.take().is_none() {
            return;
        }
        self.announcement = ExpectedAnnouncement::Retired;
    }

    /// How many replicas of every assignment hold every revision, in one fixed order.
    fn holding_counts(&self) -> Vec<usize> {
        let Some(production) = self.production.as_ref() else {
            return Vec::new();
        };
        let mut counts = Vec::new();
        for assigned in 0..16 {
            let replicas = self.assignment(assigned);
            for revision in 0..u64::from(PROPERTY_REVISIONS) {
                counts.push(
                    production.with_progress(|progress| progress.holding(&replicas, revision)),
                );
            }
        }
        counts
    }

    fn check(&mut self) {
        match self.announcement {
            ExpectedAnnouncement::Offering(_) => assert!(
                self.announcer.is_some(),
                "an offered revision always has an announcer driving it"
            ),
            ExpectedAnnouncement::Idle => assert!(self.announcer.is_none()),
            ExpectedAnnouncement::Retired => {}
        }
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let all = self.assignment(0b1111);
        let ready = production.ready_replicas(&all);
        for (index, replica) in self.replicas.iter().enumerate() {
            let held = production.with_progress(|progress| progress.held(replica));
            assert_eq!(
                held, self.expected[index].held,
                "a replica's progress is the highest revision it reported"
            );
            let expected = &self.expected[index];
            assert_eq!(
                ready.contains(replica),
                expected.is_ready(),
                "a replica takes offers as its newest switch said"
            );
            if let (Some(live), Some((said_in, _, false))) = (expected.live, expected.said) {
                assert_eq!(said_in, live, "a refusal ends with the run that made it");
            }
        }
        let holding = self.holding_counts();
        for (now, before) in holding.iter().zip(&self.holding) {
            assert!(
                now >= before,
                "a quorum of replicas holding a revision never shrinks"
            );
        }
        self.holding = holding;
    }
}

#[test]
fn bolero_replica_progress_keeps_the_monotonic_quorum_contract() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut property = ReplicationProperty::new();
            property.run(Operation::decode(bytes));
        });
}

#[test]
fn bolero_replica_progress_follows_owner_history_after_crash_and_replacement() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let replication = CheckpointReplication::new();
            let replica = node("node-2");
            let mut lineage = 1_u64;
            let mut held = None::<u64>;
            replication.set_lineage(CheckpointLineage::new(lineage));
            for step in bytes.as_chunks::<3>().0 {
                match step[0] % 4 {
                    0 => {
                        // A crashed owner or a replacement starts a later committed history.
                        lineage += 1;
                        held = None;
                        replication.set_lineage(CheckpointLineage::new(lineage));
                    }
                    1 => {
                        let lsm = u64::from(step[1]);
                        held = Some(held.map_or(lsm, |previous| previous.max(lsm)));
                        replication.record_in_line(
                            &replica,
                            CheckpointRevision::new(CheckpointLineage::new(lineage), lsm),
                        );
                    }
                    2 => {
                        // The history before the transition arrives late, and so does an
                        // acknowledgement sent in it.
                        replication.set_lineage(CheckpointLineage::new(lineage - 1));
                        replication.record_in_line(
                            &replica,
                            CheckpointRevision::new(
                                CheckpointLineage::new(lineage - 1),
                                u64::from(step[1]),
                            ),
                        );
                    }
                    _ => {
                        // The new history may begin at a lower local revision than the old one.
                        let lsm = u64::from(step[1] % 4);
                        lineage += 1;
                        held = Some(lsm);
                        replication.set_lineage(CheckpointLineage::new(lineage));
                        replication.record_in_line(
                            &replica,
                            CheckpointRevision::new(CheckpointLineage::new(lineage), lsm),
                        );
                    }
                }
                assert_eq!(
                    replication.with_progress(|progress| progress.held(&replica)),
                    held,
                    "only reports from the current committed history count"
                );
            }
        });
}
