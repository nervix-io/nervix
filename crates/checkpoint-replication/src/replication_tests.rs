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

fn take_for(announcers: Vec<Announcer>, name: &str) -> Announcer {
    let target = node(name);
    announcers
        .into_iter()
        .find(|announcer| announcer.replica() == &target)
        .assured("an announcer started for the named replica")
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
    let former_announcer = take_for(replication.offer(51, || nodes(&["node-2"])), "node-2");
    assert!(!former_announcer.is_ended());

    replication.set_lineage(current);
    assert!(
        former_announcer.is_ended(),
        "a later owner history cancels running announcers from the history before"
    );
    replication.record_in_line(&replica, CheckpointRevision::new(former, 51));
    assert_eq!(
        replication.with_progress(|progress| progress.held(&replica)),
        None
    );
    let mut announcer = take_for(replication.offer(2, || nodes(&["node-2"])), "node-2");
    drop(former_announcer);
    assert_eq!(announcer.lineage(), Some(current));
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 2 }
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
    let announcers = replication.offer(2, || nodes(&["node-2", "node-3"]));
    assert_eq!(announcers.len(), 1);
    let mut announcer = take_for(announcers, "node-2");

    replication.set_lineage(CheckpointLineage::new(10));

    assert!(!announcer.is_ended());
    assert_eq!(
        replication.with_progress(|progress| progress.held(&node("node-3"))),
        Some(2)
    );
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 2 }
    );
}

#[test]
fn each_replica_gets_its_own_announcer_and_never_waits_for_another() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    let announcers = replication.offer(3, || replicas.clone());
    assert_eq!(announcers.len(), 2);
    let mut iter = announcers.into_iter();
    let mut blocked = iter.next().assured("node-2 announcer started");
    let mut healthy = iter.next().assured("node-3 announcer started");
    assert_eq!(blocked.replica(), &node("node-2"));
    assert_eq!(healthy.replica(), &node("node-3"));

    assert!(
        replication.offer(2, || replicas.clone()).is_empty(),
        "an older offer starts no new announcer while both replicas are offering"
    );
    // `blocked` takes revision 3 and hangs mid-send; `healthy` finishes revision 3.
    assert_eq!(blocked.next(|| true), AnnouncerStep::Offer { revision: 3 });
    assert_eq!(healthy.next(|| true), AnnouncerStep::Offer { revision: 3 });
    healthy.delivered();
    assert_eq!(healthy.next(|| true), AnnouncerStep::Finished);

    // Revision 5 arrives while `blocked` is still hung on 3: `healthy` gets a fresh announcer at
    // once, while `blocked` keeps its single announcer and picks up 5 once its send completes.
    let second = replication.offer(5, || replicas.clone());
    assert_eq!(second.len(), 1);
    let mut healthy_next = take_for(second, "node-3");
    assert_eq!(
        healthy_next.next(|| true),
        AnnouncerStep::Offer { revision: 5 }
    );
    healthy_next.delivered();
    assert_eq!(healthy_next.next(|| true), AnnouncerStep::Finished);

    blocked.delivered();
    assert_eq!(blocked.next(|| true), AnnouncerStep::Offer { revision: 5 });
    replication.record(&node("node-2"), 5);
    assert_eq!(blocked.next(|| true), AnnouncerStep::Finished);
}

#[test]
fn a_revision_is_offered_to_each_replica_once() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    for mut announcer in replication.offer(3, || replicas.clone()) {
        assert_eq!(
            announcer.next(|| true),
            AnnouncerStep::Offer { revision: 3 }
        );
        announcer.delivered();
        assert_eq!(
            announcer.next(|| true),
            AnnouncerStep::Finished,
            "nothing offers a revision again to a replica it was offered to"
        );
    }
    assert!(
        replication.offer(3, || replicas.clone()).is_empty(),
        "offering the same revision again starts no announcer"
    );
    let next = replication.offer(4, || replicas.clone());
    assert_eq!(next.len(), 2);
    for mut announcer in next {
        assert_eq!(
            announcer.next(|| true),
            AnnouncerStep::Offer { revision: 4 }
        );
    }
}

#[test]
fn an_undelivered_offer_clears_offered_so_the_next_step_offers_again() {
    let replication = CheckpointReplication::new();
    let mut announcer = take_for(replication.offer(3, || nodes(&["node-2"])), "node-2");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 3 }
    );
    announcer.undelivered();
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 3 },
        "an undelivered offer is offered again at the next step"
    );
    announcer.delivered();
    assert_eq!(announcer.next(|| true), AnnouncerStep::Finished);
}

#[test]
fn a_replica_that_is_not_ready_is_offered_nothing_until_it_is_ready_again() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    replication.replica_not_ready(&node("node-2"), switch(7, 1), live(7));
    let announcers = replication.offer(3, || replicas.clone());
    assert_eq!(announcers.len(), 1);
    let mut announcer = take_for(announcers, "node-3");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 3 }
    );
    announcer.delivered();
    assert_eq!(announcer.next(|| true), AnnouncerStep::Finished);
    assert_eq!(
        replication.ready_replicas(&replicas),
        nodes(&["node-3"]),
        "a replica that said it is not ready does not take offers"
    );
    assert!(!replication.is_replica_ready(&node("node-2")));
    assert!(replication.is_replica_ready(&node("node-3")));

    assert!(replication.replica_ready(&node("node-2"), switch(7, 2)));
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("a replica ready again is offered the newest revision");
    assert_eq!(resumed.replica(), &node("node-2"));
    assert_eq!(resumed.next(|| true), AnnouncerStep::Offer { revision: 3 });
    resumed.delivered();
    assert_eq!(resumed.next(|| true), AnnouncerStep::Finished);
}

#[test]
fn a_late_switch_never_overrides_a_newer_one() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut announcer = take_for(replication.offer(1, || replicas.clone()), "node-2");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 1 }
    );
    announcer.delivered();
    assert_eq!(announcer.next(|| true), AnnouncerStep::Finished);
    drop(announcer);
    assert!(replication.replica_ready(&node("node-2"), switch(7, 5)));
    let mut resumed = replication
        .offer_again(&node("node-2"))
        .assured("a replica ready again is offered the newest revision");
    replication.replica_not_ready(&node("node-2"), switch(7, 4), live(7));
    assert_eq!(
        resumed.next(|| true),
        AnnouncerStep::Offer { revision: 1 },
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
    assert!(
        replication.offer(3, || replicas.clone()).is_empty(),
        "a replica that refused starts no announcer"
    );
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
    assert_eq!(resumed.next(|| true), AnnouncerStep::Offer { revision: 3 });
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
    let announcers = replication.offer(1, || replicas.clone());
    assert_eq!(announcers.len(), 1);
    let mut announcer = take_for(announcers, "node-3");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 1 }
    );
}

#[test]
fn a_continuing_owner_history_reoffers_the_newest_revision_and_keeps_it_for_ready_replicas() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2", "node-3"]);
    let former = CheckpointLineage::new(10);
    let later = CheckpointLineage::new(11);
    replication.set_lineage(former);
    replication.replica_not_ready(&node("node-3"), switch(7, 1), live(7));
    let mut former_announcer = take_for(replication.offer(5, || replicas.clone()), "node-2");
    assert_eq!(
        former_announcer.next(|| true),
        AnnouncerStep::Offer { revision: 5 }
    );
    replication.record_in_line(&node("node-2"), CheckpointRevision::new(former, 5));

    let continued_announcers = replication.continue_lineage(later, None, || replicas.clone());
    assert_eq!(
        continued_announcers.len(),
        1,
        "only ready replicas get announcers in the later history"
    );
    let mut continued = take_for(continued_announcers, "node-2");
    assert_eq!(continued.lineage(), Some(later));
    assert!(
        former_announcer.is_ended(),
        "an announcer from the earlier history ends once the later history begins"
    );
    assert_eq!(
        former_announcer.next(|| true),
        AnnouncerStep::Finished,
        "an announcer from the earlier history finishes once the later history begins"
    );
    assert_eq!(
        replication.with_progress(|progress| progress.held(&node("node-2"))),
        None,
        "confirmations of the earlier history do not count in the later one"
    );
    assert_eq!(
        continued.next(|| true),
        AnnouncerStep::Offer { revision: 5 },
        "ready replicas are offered the newest revision once in the later history"
    );
    continued.delivered();
    assert_eq!(continued.next(|| true), AnnouncerStep::Finished);
    drop(continued);

    assert!(replication.replica_ready(&node("node-3"), switch(7, 2)));
    let mut resumed = replication
        .offer_again(&node("node-3"))
        .assured("a replica ready again after the change is offered the newest revision");
    assert_eq!(resumed.lineage(), Some(later));
    assert_eq!(resumed.next(|| true), AnnouncerStep::Offer { revision: 5 });
    resumed.delivered();
    assert_eq!(resumed.next(|| true), AnnouncerStep::Finished);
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
        replication
            .continue_lineage(second, None, || replicas.clone())
            .is_empty(),
        "a state that neither offered nor holds a revision offers nothing"
    );
    assert!(
        replication.offer_again(&node("node-2")).is_none(),
        "nothing is on record to offer again"
    );

    let mut held = take_for(
        replication.continue_lineage(third, Some(4), || replicas.clone()),
        "node-2",
    );
    assert_eq!(held.lineage(), Some(third));
    assert_eq!(held.next(|| true), AnnouncerStep::Offer { revision: 4 });
    held.delivered();
    assert!(
        replication
            .continue_lineage(second, Some(9), || replicas.clone())
            .is_empty(),
        "an earlier continuing history changes nothing"
    );
    assert!(
        replication
            .continue_lineage(third, Some(9), || replicas.clone())
            .is_empty(),
        "the same history changes nothing"
    );
    assert_eq!(held.next(|| true), AnnouncerStep::Finished);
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
    let mut announcer = take_for(replication.offer(2, || replicas.clone()), "node-2");
    replication.record(&node("node-2"), 2);
    assert_eq!(announcer.next(|| true), AnnouncerStep::Finished);
    drop(announcer);
    assert!(replication.replica_ready(&node("node-2"), switch(1, 1)));
    assert!(
        replication.offer_again(&node("node-2")).is_none(),
        "a replica that already holds the newest revision starts no announcer"
    );
}

#[test]
fn offer_again_and_offer_again_at_respect_readiness_and_raise_newest() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut announcer = take_for(replication.offer(3, || replicas.clone()), "node-2");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 3 }
    );
    announcer.delivered();
    assert_eq!(announcer.next(|| true), AnnouncerStep::Finished);
    drop(announcer);

    let mut again = replication
        .offer_again(&node("node-2"))
        .assured("a replica offered again starts an announcer");
    assert_eq!(
        again.next(|| true),
        AnnouncerStep::Offer { revision: 3 },
        "the replica offered again hears the newest revision once more"
    );
    again.delivered();
    assert_eq!(again.next(|| true), AnnouncerStep::Finished);
    drop(again);

    let mut raised = replication
        .offer_again_at(&node("node-2"), 5)
        .assured("offer_again_at raises newest and starts an announcer");
    assert_eq!(raised.next(|| true), AnnouncerStep::Offer { revision: 5 });
    raised.delivered();
    assert_eq!(raised.next(|| true), AnnouncerStep::Finished);
    drop(raised);

    replication.replica_not_ready(&node("node-2"), switch(1, 1), live(1));
    assert!(
        replication.offer_again(&node("node-2")).is_none(),
        "a replica that said it is not ready starts no announcer"
    );
    assert!(
        replication.offer_again_at(&node("node-2"), 6).is_none(),
        "offer_again_at updates newest without starting an announcer for a non-ready replica"
    );
    assert_eq!(replication.newest_offered(), Some(6));
}

#[test]
fn an_offer_after_the_announcement_ended_starts_another_announcer() {
    let replication = CheckpointReplication::new();
    let replicas = nodes(&["node-2"]);
    let mut first = take_for(replication.offer(1, || replicas.clone()), "node-2");
    replication.record(&node("node-2"), 1);
    assert_eq!(first.next(|| true), AnnouncerStep::Finished);

    let mut second = take_for(replication.offer(2, || replicas.clone()), "node-2");
    assert_eq!(second.next(|| true), AnnouncerStep::Offer { revision: 2 });
    second.delivered();
    drop(first);
    assert!(
        replication.offer(3, || replicas.clone()).is_empty(),
        "dropping a finished announcer leaves its successor's announcement in place"
    );
    assert_eq!(second.next(|| true), AnnouncerStep::Offer { revision: 3 });
}

#[test]
fn a_placement_without_replicas_records_newest_and_starts_no_announcer() {
    let replication = CheckpointReplication::new();
    assert!(replication.offer(4, BTreeSet::new).is_empty());
    assert_eq!(replication.newest_offered(), Some(4));
    let mut joined = replication
        .offer_again(&node("node-2"))
        .assured("a replica added later receives the recorded revision");
    assert_eq!(joined.next(|| true), AnnouncerStep::Offer { revision: 4 });
}

#[test]
fn a_cancelled_announcer_hands_its_slot_and_undelivered_offer_back() {
    let replication = CheckpointReplication::new();
    let mut announcer = take_for(replication.offer(1, || nodes(&["node-2"])), "node-2");
    assert_eq!(
        announcer.next(|| true),
        AnnouncerStep::Offer { revision: 1 }
    );
    // Dropping before calling delivered() cancels the in-flight send.
    drop(announcer);
    let mut successor = take_for(replication.offer(1, || nodes(&["node-2"])), "node-2");
    assert_eq!(
        successor.next(|| true),
        AnnouncerStep::Offer { revision: 1 },
        "cancelling mid-send hands back both the slot and the undelivered revision"
    );
}

#[test]
fn a_retired_replication_offers_nothing_and_ends_its_announcers() {
    let replication = CheckpointReplication::new();
    let mut announcer = take_for(replication.offer(1, || nodes(&["node-2"])), "node-2");
    assert!(!announcer.is_ended());
    drop(replication);
    assert!(
        announcer.is_ended(),
        "dropping the replication cancels every active announcer's end token"
    );
    assert_eq!(
        announcer.next(|| true),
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
    let mut announcers = replication.offer(1, || nodes(&["node-2"]));
    assert_eq!(
        announcers.len(),
        1,
        "an idle replication starts an announcer"
    );
    let mut announcer = announcers.pop().assured("one announcer");
    let confirmations = replication.confirmations();
    drop(replication);
    assert!(
        announcer.is_ended(),
        "dropping the state cancels the announcer's end signal"
    );
    assert_eq!(
        announcer.next(|| true),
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
    /// The owner offers a revision while `assigned` names the current replicas.
    Offer { revision: u64, assigned: u8 },
    /// One replica's running announcer steps while `assigned` says whether it is still assigned.
    Step { replica: usize, assigned: bool },
    /// One replica's in-flight offer finishes delivery.
    Delivered { replica: usize },
    /// One replica's in-flight offer ends undelivered (for example `TargetLeft`).
    Undelivered { replica: usize },
    /// The task driving one replica's announcer is cancelled.
    Cancel { replica: usize },
    /// The replicated state goes away.
    Retire,
    /// A replica says, with a switch, that it takes offers again.
    Ready { replica: usize, switch: (u64, u64) },
    /// A replica says, with a switch, that it cannot take offers.
    NotReady { replica: usize, switch: (u64, u64) },
    /// The member list names a run of a replica, or no longer names one.
    Listed { replica: usize, run: Option<u64> },
    /// A replica is offered again at a possibly newer revision (for example Kafka offsets).
    OfferAgainAt { replica: usize, revision: u64 },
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
            let operation = match chunk[0] % 15 {
                0..=2 => Self::Report {
                    replica,
                    revision: u64::from(chunk[2] % PROPERTY_REVISIONS),
                },
                3 | 4 => Self::Offer {
                    revision: u64::from(chunk[1] % PROPERTY_REVISIONS),
                    assigned: chunk[2] % 16,
                },
                5 | 6 => Self::Step {
                    replica,
                    assigned: (chunk[2] & 1) != 0,
                },
                7 => Self::Delivered { replica },
                8 => Self::Undelivered { replica },
                9 => Self::Cancel { replica },
                10 => Self::Retire,
                11 => Self::Ready { replica, switch },
                12 => Self::NotReady { replica, switch },
                13 => Self::Listed {
                    replica,
                    run: match chunk[2] % 3 {
                        0 => None,
                        1 => Some(0),
                        _ => Some(1),
                    },
                },
                _ => {
                    if (chunk[2] & 1) == 0 {
                        Self::OfferAgainAt {
                            replica,
                            revision: u64::from((chunk[2] >> 1) % PROPERTY_REVISIONS),
                        }
                    } else {
                        Self::History
                    }
                }
            };
            operations.push(operation);
        }
        operations
    }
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
    /// The revision currently in flight on this replica's announcer, if any.
    in_flight: Option<u64>,
}

impl ExpectedReplica {
    fn is_ready(&self) -> bool {
        match self.said {
            Some((_, _, ready)) => ready,
            None => true,
        }
    }

    fn holds(&self, revision: u64) -> bool {
        self.held.is_some_and(|held| held >= revision)
    }

    fn was_offered(&self, revision: u64) -> bool {
        self.offered.is_some_and(|offered| offered >= revision)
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
    /// Each replica's independent announcer while one runs.
    announcers: [Option<Announcer>; PROPERTY_REPLICAS],
    expected: [ExpectedReplica; PROPERTY_REPLICAS],
    /// The newest revision the owner offered in its current history.
    newest: Option<u64>,
    /// How many committed histories the owner went through.
    histories: u64,
    retired: bool,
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
            announcers: std::array::from_fn(|_| None),
            expected: [ExpectedReplica::default(); PROPERTY_REPLICAS],
            newest: None,
            histories: 0,
            retired: false,
            holding: Vec::new(),
        };
        property.holding = property.holding_counts();
        property
    }

    fn run(&mut self, operations: Vec<Operation>) {
        for operation in operations {
            match operation {
                Operation::Report { replica, revision } => self.report(replica, revision),
                Operation::Offer { revision, assigned } => self.offer(revision, assigned),
                Operation::Step { replica, assigned } => self.step(replica, assigned),
                Operation::Delivered { replica } => self.delivered(replica),
                Operation::Undelivered { replica } => self.undelivered(replica),
                Operation::Cancel { replica } => self.cancel(replica),
                Operation::Retire => self.retire(),
                Operation::Ready { replica, switch } => self.ready(replica, switch),
                Operation::NotReady { replica, switch } => self.not_ready(replica, switch),
                Operation::Listed { replica, run } => self.listed(replica, run),
                Operation::OfferAgainAt { replica, revision } => {
                    self.offer_again_at(replica, revision)
                }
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

    fn index_of(&self, name: &ClusterNodeName) -> usize {
        self.replicas
            .iter()
            .position(|replica| replica == name)
            .assured("every announcer belongs to a known property replica")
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

    fn expect_replica_start(&mut self, replica: usize, newest: u64, started: Option<Announcer>) {
        let state = &self.expected[replica];
        let should_start = !self.retired
            && self.announcers[replica].is_none()
            && !state.holds(newest)
            && state.is_ready()
            && !state.was_offered(newest);
        assert_eq!(
            started.is_some(),
            should_start,
            "an announcer starts for a replica iff it is live, idle, ready, lagging, and unoffered"
        );
        if let Some(announcer) = started {
            assert_eq!(announcer.replica(), &self.replicas[replica]);
            self.announcers[replica] = Some(announcer);
        }
    }

    fn offer(&mut self, revision: u64, assigned: u8) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let replicas = self.assignment(assigned);
        let started = production.offer(revision, || replicas.clone());
        let newest = match self.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        };
        self.newest = Some(newest);

        let mut by_replica: [Option<Announcer>; PROPERTY_REPLICAS] = std::array::from_fn(|_| None);
        for announcer in started {
            let index = self.index_of(announcer.replica());
            assert!(
                by_replica[index].is_none(),
                "offer starts at most one announcer per replica"
            );
            assert!(
                replicas.contains(announcer.replica()),
                "offer starts announcers only for assigned replicas"
            );
            by_replica[index] = Some(announcer);
        }
        for (index, started) in by_replica.into_iter().enumerate() {
            if replicas.contains(&self.replicas[index]) {
                self.expect_replica_start(index, newest, started);
            } else {
                assert!(started.is_none());
            }
        }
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
        self.expect_replica_start(replica, newest, started);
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
        self.expect_replica_start(replica, newest, started);
    }

    fn offer_again_at(&mut self, replica: usize, revision: u64) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        let newest = match self.newest {
            Some(newest) => newest.max(revision),
            None => revision,
        };
        self.newest = Some(newest);
        self.expected[replica].offered = None;
        let started = production.offer_again_at(&self.replicas[replica], revision);
        self.expect_replica_start(replica, newest, started);
    }

    /// The owner goes on in a later history: progress and offers begin anew, every announcer of the
    /// history before ends and its token cancels, and what each replica said goes on.
    fn history(&mut self) {
        let Some(production) = self.production.as_ref() else {
            return;
        };
        self.histories += 1;
        production.set_lineage(CheckpointLineage::new(self.histories));
        for expected in &mut self.expected {
            expected.held = None;
            expected.offered = None;
            expected.in_flight = None;
        }
        self.newest = None;
        for slot in &mut self.announcers {
            if let Some(mut former) = slot.take() {
                assert!(
                    former.is_ended(),
                    "a later history cancels every earlier announcer's end token"
                );
                assert_eq!(
                    former.next(|| true),
                    AnnouncerStep::Finished,
                    "an announcer offers nothing in a later history"
                );
            }
        }
        self.holding = self.holding_counts();
    }

    fn step(&mut self, replica: usize, assigned: bool) {
        let Some(announcer) = self.announcers[replica].as_mut() else {
            return;
        };
        let step = announcer.next(|| assigned);
        self.expected[replica].in_flight = None;
        let expected = if !self.retired
            && assigned
            && let Some(newest) = self.newest
            && !self.expected[replica].holds(newest)
            && self.expected[replica].is_ready()
            && !self.expected[replica].was_offered(newest)
        {
            self.expected[replica].offered = Some(newest);
            self.expected[replica].in_flight = Some(newest);
            AnnouncerStep::Offer { revision: newest }
        } else {
            AnnouncerStep::Finished
        };
        assert_eq!(step, expected);
        if step == AnnouncerStep::Finished {
            self.announcers[replica] = None;
        }
    }

    fn delivered(&mut self, replica: usize) {
        let Some(announcer) = self.announcers[replica].as_mut() else {
            return;
        };
        announcer.delivered();
        self.expected[replica].in_flight = None;
    }

    fn undelivered(&mut self, replica: usize) {
        let Some(announcer) = self.announcers[replica].as_mut() else {
            return;
        };
        announcer.undelivered();
        if let Some(rev) = self.expected[replica].in_flight.take()
            && !self.retired
            && self.expected[replica].offered == Some(rev)
        {
            self.expected[replica].offered = None;
        }
    }

    fn cancel(&mut self, replica: usize) {
        if self.announcers[replica].take().is_none() {
            return;
        }
        if let Some(rev) = self.expected[replica].in_flight.take()
            && !self.retired
            && self.expected[replica].offered == Some(rev)
        {
            self.expected[replica].offered = None;
        }
    }

    fn retire(&mut self) {
        if self.production.take().is_none() {
            return;
        }
        self.retired = true;
        for announcer in self.announcers.iter().flatten() {
            assert!(
                announcer.is_ended(),
                "retiring the replication cancels every active announcer's end token"
            );
        }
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
        let Some(production) = self.production.as_ref() else {
            return;
        };
        assert_eq!(production.newest_offered(), self.newest);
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
            assert_eq!(
                production.is_replica_ready(replica),
                expected.is_ready(),
                "single-replica readiness matches ready_replicas"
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
