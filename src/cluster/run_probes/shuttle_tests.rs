//! A run that begins to answer, or stops answering, racing a retained wait, explored through its
//! production owner.
//!
//! Layer: test harness.
//! - **Owns.** A run's first answer, and a run's first failed probe, cannot be lost before, during or
//!   after wait registration.
//! - **Depends on.** The production probe owner, its watcher and the Shuttle runner.
//! - **Must not know.** Gossip, consensus, elapsed time or transport behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::sync::StdArc;

use super::*;

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

fn a_first_answer_racing_a_retained_wait() {
    shuttle::future::block_on(async {
        let run = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-3").assured("the test node name is valid"),
            ClusterNodeIncarnation::new(7),
        );
        let recorded = Some(run.incarnation());
        let interval = StdArc::new(ArcSwap::from_pointee(Duration::from_secs(10)));
        let mut followed = RunProbes::default();
        followed.follow(&BTreeMap::from([(run.node_id().clone(), recorded)]));
        let (probes, receiver) = watch::channel(followed);
        let mut watcher = PresentRunsWatcher::new(receiver, &interval);
        let answering = nervix_primitives::task::spawn({
            let probes = probes.clone();
            let interval = interval.clone();
            let run = run.clone();
            async move {
                probes.send_modify(|probes| {
                    probes.record(
                        run.node_id(),
                        recorded,
                        &HealthProbeAnswer::Answered(run.clone()),
                        Instant::now(),
                        **interval.load(),
                    );
                });
            }
        });
        // The member has no observation, so no deadline wakes the wait. A missed answer leaves this
        // real owner waiting and Shuttle reports a deadlock.
        watcher.wait_for_change().await;
        assert_eq!(watcher.observed, BTreeSet::from([run]));
        answering.await.assured(
            "Shuttle fails an execution when its answering task panics, so no join observes one",
        );
        drop(probes);
    });
}

#[test]
fn shuttle_a_first_answer_racing_a_retained_wait_is_never_missed() {
    // Fair select polling requests modeled random data, so both searches supply that data.
    check_random(a_first_answer_racing_a_retained_wait, RANDOM_ITERATIONS);
    check_pct(
        a_first_answer_racing_a_retained_wait,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}

fn a_first_failure_racing_an_unreachable_wait() {
    shuttle::future::block_on(async {
        let node = ClusterNodeName::parse("node-3").assured("the test node name is valid");
        let recorded = Some(ClusterNodeIncarnation::new(7));
        let interval = StdArc::new(ArcSwap::from_pointee(Duration::from_secs(10)));
        let mut followed = RunProbes::default();
        followed.follow(&BTreeMap::from([(node.clone(), recorded)]));
        let (probes, receiver) = watch::channel(followed);
        let failing = nervix_primitives::task::spawn({
            let probes = probes.clone();
            let interval = interval.clone();
            let node = node.clone();
            async move {
                probes.send_modify(|probes| {
                    probes.record(
                        &node,
                        recorded,
                        &HealthProbeAnswer::Failed,
                        Instant::now(),
                        **interval.load(),
                    );
                });
            }
        });
        // Nothing but that failure changes the probes, and no deadline wakes the wait. A missed
        // failure leaves this real owner waiting and Shuttle reports a deadlock.
        until_followed_run_absent(receiver, &interval, &node, RunAbsence::Unreachable).await;
        failing.await.assured(
            "Shuttle fails an execution when its failing task panics, so no join observes one",
        );
        drop(probes);
    });
}

#[test]
fn shuttle_a_first_failure_racing_an_unreachable_wait_is_never_missed() {
    // Fair select polling requests modeled random data, so both searches supply that data.
    check_random(
        a_first_failure_racing_an_unreachable_wait,
        RANDOM_ITERATIONS,
    );
    check_pct(
        a_first_failure_racing_an_unreachable_wait,
        PCT_ITERATIONS,
        PCT_DEPTH,
    );
}
