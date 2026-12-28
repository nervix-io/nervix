//! A replica's late refusal racing the news that its node runs anew, explored through the
//! production owners of both.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant of the two: an owner keeps no refusal of a run that ended.
//! - **Depends on.** The production publication and watch of the live runs, an owner's production
//!   checkpoint replication and the Shuttle runner.
//! - **Must not know.** Gossip parsing, the interconnect, or what a checkpoint holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_checkpoint_replication::{
    Announcer, AnnouncerStep, CheckpointReplication, ReadinessSwitch,
};
use nervix_model_harness::shuttle::check_interleavings;

use super::*;
use crate::runtime::SubscriptionInterestIndex;

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The run of the replica's node that refuses an offer and ends.
const EARLIER_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(8);

/// The run that follows it. The clock stepped back in between, so its incarnation is lower.
const NEXT_RUN: ClusterNodeIncarnation = ClusterNodeIncarnation::new(5);

fn replica() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("a literal node name is valid")
}

/// Has the member list name `run` as the replica's.
fn publish(publication: &SubscriptionInterestPublication, run: ClusterNodeIncarnation) {
    publication.install(
        SubscriptionInterestIndex::default(),
        BTreeMap::from([(replica(), run)]),
    );
}

/// Makes every offer of `announcer` to the replica, whose present run takes and confirms it.
fn deliver(replication: &CheckpointReplication, mut announcer: Announcer) {
    while let AnnouncerStep::Offer { revision } = announcer.next(|| true) {
        replication.record(&replica(), revision);
        announcer.delivered();
    }
}

/// The replica refuses an offer, and its node ends before it could take that back. The refusal is
/// still on its way while the node starts again, and the member list names one of `named` after the
/// other, the next run last. Whether the refusal arrives before, while or after the owner learns of
/// a run, the owner offers its next copy to the replica. A refusal that counted although its run had
/// ended, or a next run that the watch missed, would leave the owner offering nothing for good,
/// because the next run knows of nothing to take back.
fn a_late_refusal_while_the_list_names(named: &'static [ClusterNodeIncarnation]) {
    shuttle::future::block_on(async move {
        let publication = StdArc::new(SubscriptionInterestPublication::new());
        publish(&publication, EARLIER_RUN);
        let mut runs = LiveRunsWatch::new(publication.clone());
        let replication = StdArc::new(CheckpointReplication::new());
        let following = nervix_primitives::task::spawn({
            let replication = replication.clone();
            // The earlier run is named by the first publication, and `named` by one more each.
            let last = u64::try_from(named.len())
                .assured("a model names a handful of runs")
                .checked_add(1)
                .assured("a model names a handful of runs");
            async move {
                while runs.seen != last {
                    for started in runs.started().await {
                        if replication.replica_runs(started.node_id(), started.incarnation())
                            && let Some(announcer) = replication.offer_again(started.node_id())
                        {
                            deliver(&replication, announcer);
                        }
                    }
                }
            }
        });
        let restarting = nervix_primitives::task::spawn({
            let publication = publication.clone();
            async move {
                for run in named {
                    publish(&publication, *run);
                }
            }
        });
        let refusal = ReadinessSwitch {
            incarnation: EARLIER_RUN,
            counter: 1,
        };
        replication.replica_not_ready(&replica(), refusal, || publication.live_run(&replica()));
        restarting.await.assured(MODEL_TASK_JOINS);
        following.await.assured(MODEL_TASK_JOINS);
        let announcer = replication
            .offer(1, || BTreeSet::from([replica()]))
            .pop()
            .assured("no announcer runs once the other tasks ended");
        deliver(&replication, announcer);
        assert_eq!(
            replication.with_progress(|progress| progress.held(&replica())),
            Some(1),
            "a refusal whose run ended keeps the next run from the owner's copies"
        );
    });
}

#[test]
fn shuttle_a_late_refusal_of_a_run_that_ended_stops_no_offer_to_the_next_one() {
    check_interleavings(|| a_late_refusal_while_the_list_names(&[NEXT_RUN]));
}

/// The run that ended counts as live for a while, so the member list can name it once more.
#[test]
fn shuttle_a_refusal_heard_while_the_list_names_an_ended_run_again_is_forgotten() {
    check_interleavings(|| {
        a_late_refusal_while_the_list_names(&[NEXT_RUN, EARLIER_RUN, NEXT_RUN]);
    });
}
