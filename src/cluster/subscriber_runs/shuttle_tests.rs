//! A run that becomes present racing the membership task's wait, explored through its production
//! owner.
//!
//! Layer: test harness.
//! - **Owns.** A run's first answer, whichever of the two probe channels reports it, reaches the
//!   task that publishes the subscription interests.
//! - **Depends on.** The production presence reading, its watcher and the Shuttle runner.
//! - **Must not know.** Gossip, relay delivery, elapsed time or transport behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_interconnect::HealthProbeAnswer;
use nervix_model_harness::shuttle::{check_pct, check_random};

use super::*;
use crate::cluster::{PeerHealthEndpoint, PeerHealthProbeOutcome, PeerHealthProbeResult};

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;
const INTERVAL: Duration = Duration::from_secs(10);

/// Which of the two channels reports that the run answered.
#[derive(Clone, Copy)]
enum Reporter {
    RunProbes,
    PeerHealth,
}

fn an_answer_racing_the_membership_tasks_wait(reporter: Reporter) {
    shuttle::future::block_on(async move {
        let run = ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-3").assured("the test node name is valid"),
            ClusterNodeIncarnation::new(7),
        );
        let recorded = Some(run.incarnation());
        let mut followed = RunProbes::default();
        followed.follow(&BTreeMap::from([(run.node_id().clone(), recorded)]));
        let mut health = PeerHealthStateSnapshot::default();
        let mut targets = health.replace_endpoints(
            [PeerHealthEndpoint::new(
                run.clone(),
                "node-3.example:7001"
                    .parse()
                    .assured("the test endpoint is a host and port"),
            )],
            &std::collections::BTreeSet::new(),
            Instant::now(),
            INTERVAL,
        );
        let presence = StdArc::new(RunPresence {
            peer_health: watch::channel(health).0,
            run_probes: watch::channel(followed).0,
            interval: StdArc::new(ArcSwap::from_pointee(INTERVAL)),
        });
        let answering = nervix_primitives::task::spawn({
            let presence = presence.clone();
            let run = run.clone();
            async move {
                match reporter {
                    Reporter::RunProbes => presence.run_probes.send_modify(|probes| {
                        probes.record(
                            run.node_id(),
                            recorded,
                            &HealthProbeAnswer::Answered(run.clone()),
                            Instant::now(),
                            INTERVAL,
                        );
                    }),
                    Reporter::PeerHealth => presence.peer_health.send_modify(|health| {
                        for target in targets.drain(..) {
                            health.record_result(
                                PeerHealthProbeResult::new(
                                    target,
                                    PeerHealthProbeOutcome::Healthy(run.clone()),
                                    Instant::now(),
                                ),
                                INTERVAL,
                            );
                        }
                    }),
                }
            }
        });
        // The task's own order: it subscribes, then reads, then waits. The run has no observation
        // yet, so no deadline wakes the wait, and a missed answer leaves it waiting: Shuttle
        // reports a deadlock.
        let mut changes = presence.watch();
        while presence.present().get(run.node_id()) != Some(&run.incarnation()) {
            nervix_primitives::task::consume_budget().await;
            changes.wait_for_change().await;
        }
        answering.await.assured(
            "Shuttle fails an execution when its answering task panics, so no join observes one",
        );
    });
}

#[test]
fn shuttle_an_answer_racing_the_membership_tasks_wait_is_never_missed() {
    // Fair select polling requests modeled random data, so both searches supply that data.
    for reporter in [Reporter::RunProbes, Reporter::PeerHealth] {
        check_random(
            move || an_answer_racing_the_membership_tasks_wait(reporter),
            RANDOM_ITERATIONS,
        );
        check_pct(
            move || an_answer_racing_the_membership_tasks_wait(reporter),
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }
}
