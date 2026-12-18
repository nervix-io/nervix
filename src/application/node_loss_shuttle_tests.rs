//! The loss judge's wait after a refused proposal, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** That a refused proposal holds every proposal while what the judge judges by changes,
//!   and that the refusal clearing, or a new leadership or membership, costs exactly one more
//!   judgement, which reads the probes as they stand by then.
//! - **Depends on.** The production judge loop and its waits, and Shuttle's scheduler.
//! - **Must not know.** Raft, what a probe found or what a verdict moves.
//!
//! The judge here stands in for the production judgement: it reads the probes as the cluster handle
//! publishes them, and consensus refuses its first proposal for an unconfirmed lease and takes every
//! later one. Leadership and the consensus progress that clears a refusal are counts published by
//! hand.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::PlacementProposalBlock;
use nervix_interconnect::{HealthProbeAnswer, RunProbes};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::{
    sync::{CancellationToken, mpsc, watch},
    task,
    time::Instant,
};
use shuttle::future::block_on;

use super::{JudgeWakes, RefusalProgress, TopologyChanges};

/// The node-unavailability interval the modeled probes are judged by.
const INTERVAL: Duration = Duration::from_secs(10);

const RANDOM_ITERATIONS: usize = 1_000;
const PCT_ITERATIONS: usize = 1_000;
const PCT_DEPTH: usize = 3;

/// Explores `invariant` under random and PCT schedules. The production wait selects among its
/// inputs, which takes random data from the scheduler, and a depth-first search refuses to supply
/// any, so it cannot explore the loop.
fn explore<F>(invariant: F)
where
    F: Fn() + Clone + Send + Sync + 'static,
{
    check_random(invariant.clone(), RANDOM_ITERATIONS);
    check_pct(invariant, PCT_ITERATIONS, PCT_DEPTH);
}

/// Leadership and membership, changed by hand: each change publishes the next count.
struct Topology(watch::Receiver<u64>);

impl TopologyChanges for Topology {
    async fn topology_changed(&mut self) -> bool {
        self.0.changed().await.is_ok()
    }
}

/// The consensus progress that can clear a refusal, made by hand: each release publishes the next
/// count. Like consensus's own, a wait compares with what was observed before the attempt, so a
/// release that lands during the attempt or before the wait still ends the wait.
struct Releases {
    published: watch::Receiver<u64>,
    observed: u64,
}

impl RefusalProgress for Releases {
    fn observe_before_attempt(&mut self) {
        self.observed = *self.published.borrow_and_update();
    }

    async fn refusal_cleared(&mut self, _block: PlacementProposalBlock) -> bool {
        loop {
            task::consume_budget().await;
            let released = *self.published.borrow_and_update();
            if released != self.observed {
                return true;
            }
            if self.published.changed().await.is_err() {
                return false;
            }
        }
    }
}

/// What one member's probes found once `results` of them failed, the first at `started`.
fn probes_after(started: Instant, results: u64) -> RunProbes {
    let node = ClusterNodeName::parse("node-3").assured("the fixture node name is valid");
    let recorded = Some(ClusterNodeIncarnation::new(7));
    let mut probes = RunProbes::default();
    probes.follow(&BTreeMap::from([(node.clone(), recorded)]));
    for result in 0..results {
        let observed_at = started
            .checked_add(Duration::from_secs(result))
            .assured("a handful of seconds fits the clock");
        assert!(probes.record(
            &node,
            recorded,
            &HealthProbeAnswer::Failed,
            observed_at,
            INTERVAL,
        ));
    }
    probes
}

/// The judge's inputs and the hands that change them, with the production loop judging on a task
/// of its own. Each judgement sends the probes it read.
struct Model {
    probes: watch::Sender<RunProbes>,
    placement: watch::Sender<u64>,
    topology: watch::Sender<u64>,
    releases: watch::Sender<u64>,
    judged: mpsc::Receiver<RunProbes>,
    shutdown: CancellationToken,
    judge: task::JoinHandle<()>,
}

impl Model {
    /// Starts the production loop over `first` probes. Its first proposal is refused for an
    /// unconfirmed lease, and every later one is taken.
    fn start(first: RunProbes) -> Self {
        let (probes, published_probes) = watch::channel(first);
        let (placement, published_placement) = watch::channel(0_u64);
        let (topology, published_topology) = watch::channel(0_u64);
        let (releases, published_releases) = watch::channel(0_u64);
        let (judgements, judged) = mpsc::channel(8);
        let shutdown = CancellationToken::new();
        let read_probes = probes.subscribe();
        let stopping = shutdown.clone();
        let judge = task::spawn(async move {
            let mut wakes = JudgeWakes {
                probes: published_probes,
                placement: published_placement,
                topology: Topology(published_topology),
                refusals: Releases {
                    published: published_releases,
                    observed: 0,
                },
            };
            let mut refused = false;
            wakes
                .judge_until_stopped(
                    &stopping,
                    || None,
                    || {
                        judgements
                            .try_send(read_probes.borrow().clone())
                            .assured("the model keeps its receiver and judges a handful of times");
                        let refusal = (!refused).then_some(PlacementProposalBlock::Quorum);
                        refused = true;
                        std::future::ready(refusal)
                    },
                )
                .await;
        });
        Self {
            probes,
            placement,
            topology,
            releases,
            judged,
            shutdown,
            judge,
        }
    }

    /// The probes the next judgement read.
    async fn next_judgement(&mut self) -> RunProbes {
        self.judged
            .recv()
            .await
            .verified("the loop judges until the model stops it")
    }

    /// Stops the loop and returns the probes of every judgement it made that the model has not
    /// read yet. The hands outlive the loop, so no input it waits on ends under it.
    async fn stop(mut self) -> Vec<RunProbes> {
        self.shutdown.cancel();
        self.judge.await.assured("the judge loop ends at shutdown");
        let mut unread = Vec::new();
        while let Ok(probes) = self.judged.try_recv() {
            unread.push(probes);
        }
        unread
    }
}

/// What can end a refusal's hold.
#[derive(Debug, Clone, Copy)]
enum Clearing {
    /// Consensus made the progress that clears the refusal.
    Release,
    /// Leadership or membership changed.
    Topology,
}

#[test]
fn shuttle_a_refused_proposal_holds_while_the_probes_and_placement_change() {
    explore(|| {
        block_on(async {
            let started = Instant::now();
            let mut model = Model::start(probes_after(started, 0));
            let refused = model.next_judgement().await;
            assert_eq!(refused, probes_after(started, 0));
            // Probe results and a committed placement input arrive while the refusal holds. Each
            // changes what the judge would propose, and none of them can clear the refusal.
            model.probes.send_replace(probes_after(started, 1));
            model.placement.send_replace(1);
            model.probes.send_replace(probes_after(started, 2));
            task::yield_now().await;
            let unread = model.stop().await;
            assert!(
                unread.is_empty(),
                "the judge proposed again while its refusal held: {unread:?}"
            );
        });
    });
}

#[test]
fn shuttle_a_cleared_refusal_costs_one_judgement_of_the_latest_probes() {
    for clearing in [Clearing::Release, Clearing::Topology] {
        explore(move || {
            block_on(async {
                let started = Instant::now();
                let mut model = Model::start(probes_after(started, 0));
                model.next_judgement().await;
                model.probes.send_replace(probes_after(started, 1));
                model.probes.send_replace(probes_after(started, 2));
                match clearing {
                    Clearing::Release => model.releases.send_replace(1),
                    Clearing::Topology => model.topology.send_replace(1),
                };
                let judged = model.next_judgement().await;
                assert_eq!(
                    judged,
                    probes_after(started, 2),
                    "after a {clearing:?} the judge read stale probes"
                );
                let unread = model.stop().await;
                assert!(
                    unread.is_empty(),
                    "a {clearing:?} cost more than one judgement: {unread:?}"
                );
            });
        });
    }
}
